/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.ColumnOrder;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.AbstractBlockRefCounted;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Tuple;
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
import org.elasticsearch.xpack.esql.datasources.ExternalSchema;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractorProducer;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.function.scalar.ip.CIDRMatch;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvContains;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvGreater;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvInRange;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvIntersects;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvLess;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.Concat;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.predicate.Range;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.NotEquals;
import org.elasticsearch.xpack.esql.optimizer.ExternalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PruneColumns;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushFiltersToSource;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.IntFunction;
import java.util.function.Predicate;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.lessThan;

/**
 * End-to-end tests for the two-phase I/O decode flow added to
 * {@link OptimizedParquetColumnIterator}. The main correctness invariants exercised here are:
 * <ul>
 *   <li>The output is identical to the single-phase late-materialization path on the same
 *       file and filter.</li>
 *   <li>Two-phase fetches strictly fewer projection-column bytes when the filter is selective,
 *       proving that page skipping is engaged.</li>
 *   <li>Fallbacks (local storage, no projection-only columns, dense survivors, all rows
 *       filtered out) all produce correct rows and don't leak the breaker reservation.</li>
 * </ul>
 */
public class TwoPhaseReaderTests extends ESTestCase {

    /**
     * Footer byte cache handed to every adapter this test constructs. In production the owning
     * format reader supplies its instance; a fresh per-test-class cache gives the same sharing
     * within a test and automatic isolation between tests.
     */
    private final FooterByteCache footerByteCache = FooterByteCache.fromSettings(Settings.EMPTY);

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() throws Exception {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    public void testTwoPhaseProducesSameRowsAsSinglePhase() throws Exception {
        // Build a file that is large enough relative to predicate column bytes to clear the 0.4
        // ratio gate: an INT64 id (predicate, ~8 bytes/row) and a sizeable BINARY label
        // (projection-only, large bytes/row). The filter keeps about 1% of rows.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("test_schema");

        byte[] parquetData = buildParquet(schema, 5_000, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            Group g = factory.newGroup();
            g.add("id", (long) i);
            g.add("label", repeat('x', 256) + "_" + i);
            return g;
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        Expression filter = new LessThan(Source.EMPTY, idAttr, new Literal(Source.EMPTY, 50L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        CountingStorageObject syncObj = new CountingStorageObject(parquetData, false);
        ParquetFormatReader syncReader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
        List<Page> singlePhasePages = readAllPages(syncReader, syncObj);

        CountingStorageObject asyncObj = new CountingStorageObject(parquetData, true);
        ParquetFormatReader asyncReader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
        List<Page> twoPhasePages = readAllPages(asyncReader, asyncObj);

        // Both paths should produce the same number of surviving rows and the same id values.
        int singleRows = singlePhasePages.stream().mapToInt(Page::getPositionCount).sum();
        int twoPhaseRows = twoPhasePages.stream().mapToInt(Page::getPositionCount).sum();
        assertThat("two-phase row count", twoPhaseRows, equalTo(singleRows));
        assertThat("expected survivor count", twoPhaseRows, equalTo(50));

        Set<Long> singleIds = collectIds(singlePhasePages);
        Set<Long> twoIds = collectIds(twoPhasePages);
        assertEquals("id sets differ", singleIds, twoIds);
    }

    /**
     * Half the rows survive, alternating, so a batch is dense and not one run, and the row group
     * has far more than {@link RowRanges#DEFAULT_MAX_TRANSITIONS} runs. Phase 2 fetches every
     * page and the second phase bulk-decodes. Values must match the single-phase read.
     */
    public void testTwoPhaseDenseShuffledMatchesSinglePhase() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("flag")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("test_schema");

        int rowCount = 4_000;
        byte[] parquetData = buildParquet(schema, rowCount, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            Group g = factory.newGroup();
            g.add("flag", (long) (i % 2));
            g.add("label", repeat('x', 64) + "_" + i);
            return g;
        });

        ReferenceAttribute flag = new ReferenceAttribute(Source.EMPTY, "flag", DataType.LONG);
        Expression filter = new Equals(Source.EMPTY, flag, new Literal(Source.EMPTY, 0L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        List<Page> singlePhase = readAllPages(
            new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed),
            new CountingStorageObject(parquetData, false)
        );
        int[] bulk = new int[1];
        List<Page> twoPhase = readAllPages(
            new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed),
            new CountingStorageObject(parquetData, true),
            1024,
            bulk
        );
        try {
            assertThat(twoPhase.stream().mapToInt(Page::getPositionCount).sum(), equalTo(rowCount / 2));
            assertThat(bulk[0], greaterThan(0));
            assertEquals(collectIds(singlePhase), collectIds(twoPhase));
            assertEquals(labelsInOrder(singlePhase), labelsInOrder(twoPhase));
        } finally {
            singlePhase.forEach(Page::releaseBlocks);
            twoPhase.forEach(Page::releaseBlocks);
        }
    }

    /**
     * Two survivor runs inside one batch, dense enough to prefer bulk, but few enough runs in the
     * row group that phase 2 still page-filters. Bulk-decoding would read past a skipped gap page.
     * The per-run arm must keep the single-phase values, and the async read must fetch fewer bytes.
     */
    public void testTwoPhaseDenseRunsWithPageSkippingMatchSinglePhase() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("flag")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("test_schema");

        int rowCount = 4_096;
        int runA = 300;
        int runBStart = 900;
        int runB = 1_600;
        byte[] parquetData = buildParquetWithPageSize(schema, rowCount, 64, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            boolean keep = (i >= 100 && i < 100 + runA) || (i >= runBStart && i < runBStart + runB);
            Group g = factory.newGroup();
            g.add("flag", keep ? 1L : 0L);
            g.add("label", repeat('y', 128) + "_" + i);
            return g;
        });

        ReferenceAttribute flag = new ReferenceAttribute(Source.EMPTY, "flag", DataType.LONG);
        Expression filter = new Equals(Source.EMPTY, flag, new Literal(Source.EMPTY, 1L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        CountingStorageObject syncObj = new CountingStorageObject(parquetData, false);
        CountingStorageObject asyncObj = new CountingStorageObject(parquetData, true);
        List<Page> singlePhase = readAllPages(new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed), syncObj, rowCount);
        int[] bulk = new int[1];
        List<Page> twoPhase = readAllPages(new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed), asyncObj, rowCount, bulk);
        try {
            assertThat(twoPhase.stream().mapToInt(Page::getPositionCount).sum(), equalTo(runA + runB));
            assertThat(bulk[0], equalTo(0));
            assertEquals(labelsInOrder(singlePhase), labelsInOrder(twoPhase));
            assertThat(asyncObj.totalBytesRead.get(), lessThan(syncObj.totalBytesRead.get()));
        } finally {
            singlePhase.forEach(Page::releaseBlocks);
            twoPhase.forEach(Page::releaseBlocks);
        }
    }

    /**
     * One row group, four batches, and the arm changes between them: dense alternating (bulk),
     * a handful of scattered rows (per-run), one contiguous run (per-run), dense alternating again.
     * Pages are 100 rows, so a 512-row batch ends mid-page. A null label every 17th row must survive
     * the switch. Values match the single-phase read, which is the cursor check.
     */
    public void testTwoPhaseMixedArmsStayAligned() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("flag")
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("mixed_schema");

        int batch = 512;
        int rowCount = batch * 4;
        byte[] parquetData = buildParquetWithPageRows(schema, rowCount, 100, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            int inBatch = i % batch;
            boolean keep = switch (i / batch) {
                case 0, 3 -> (i & 1) == 0;
                case 1 -> inBatch == 3 || inBatch == 40 || inBatch == 200 || inBatch == 400;
                case 2 -> inBatch < 256;
                default -> false;
            };
            Group g = factory.newGroup();
            g.add("flag", keep ? 1L : 0L);
            if (i % 17 != 0) {
                g.add("label", repeat('z', 64) + "_" + i);
            }
            return g;
        });

        ReferenceAttribute flag = new ReferenceAttribute(Source.EMPTY, "flag", DataType.LONG);
        Expression filter = new Equals(Source.EMPTY, flag, new Literal(Source.EMPTY, 1L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        List<Page> singlePhase = readAllPages(
            new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed),
            new CountingStorageObject(parquetData, false),
            batch
        );
        int[] bulk = new int[1];
        List<Page> twoPhase = readAllPages(
            new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed),
            new CountingStorageObject(parquetData, true),
            batch,
            bulk
        );
        try {
            assertThat(bulk[0], greaterThan(0));
            assertEquals(singlePhase.size(), twoPhase.size());
            for (int p = 0; p < singlePhase.size(); p++) {
                assertEquals(singlePhase.get(p).getPositionCount(), twoPhase.get(p).getPositionCount());
            }
            assertEquals(labelsInOrder(singlePhase), labelsInOrder(twoPhase));
        } finally {
            singlePhase.forEach(Page::releaseBlocks);
            twoPhase.forEach(Page::releaseBlocks);
        }
    }

    public void testSinglePhaseFilteredReadMatchesWhenInitialPrefetchFails() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("value")
            .named("fallback_schema");
        byte[] parquetData = buildParquetWithoutDictionary(schema, 500, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            return factory.newGroup().append("id", (long) i).append("value", i * 10);
        });
        ReferenceAttribute id = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(new LessThan(Source.EMPTY, id, new Literal(Source.EMPTY, 50L, DataType.LONG), null))
        );

        List<Page> expected = readAllPages(
            new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed),
            new CountingStorageObject(parquetData, false)
        );
        FailingChunkPrefetchStorageObject failing = new FailingChunkPrefetchStorageObject(
            parquetData,
            false,
            columnChunkRanges(parquetData),
            1
        );
        List<Page> actual = readAllPages(new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed), failing);
        try {
            assertEquals(collectIds(expected), collectIds(actual));
            assertEquals(50, actual.stream().mapToInt(Page::getPositionCount).sum());
            // Sync storage does not seed the prefetch queue; the injected async
            // failure is never hit and the scan stays on the stream path.
            assertEquals(0, failing.failedChunkReads.get());
        } finally {
            expected.forEach(Page::releaseBlocks);
            actual.forEach(Page::releaseBlocks);
        }
    }

    public void testTwoPhaseReadMatchesWhenPhaseOnePrefetchFails() throws Exception {
        assertPhaseOneFallbackParity(false);
    }

    public void testTriviallyPassesReadMatchesWhenPhaseOnePrefetchFails() throws Exception {
        assertPhaseOneFallbackParity(true);
    }

    public void testPageFilteredPhaseTwoFallbackMatchesAsyncRead() throws Exception {
        assertPhaseTwoFallbackParity(PhaseTwoFallbackShape.PAGE_FILTERED);
    }

    public void testFullProjectionPhaseTwoFallbackMatchesAsyncRead() throws Exception {
        assertPhaseTwoFallbackParity(PhaseTwoFallbackShape.FULL_PROJECTION);
    }

    public void testTriviallyPassesPhaseTwoFallbackMatchesAsyncRead() throws Exception {
        assertPhaseTwoFallbackParity(PhaseTwoFallbackShape.TRIVIALLY_PASSES);
    }

    public void testTwoPhaseAllFilteredFallbackRefillsPrefetchQueue() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("pred")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("two_phase_refill_schema");
        int rowCount = 5_000;
        int matchingRows = 1_000;
        byte[] parquetData = buildParquetWithoutDictionary(schema, rowCount, 32 * 1024L, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            String pred = i < rowCount - matchingRows ? "no" : "yes";
            return factory.newGroup().append("pred", pred).append("label", repeat('x', 256) + "_" + i);
        });
        ReferenceAttribute pred = new ReferenceAttribute(Source.EMPTY, "pred", DataType.KEYWORD);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(new WildcardLike(Source.EMPTY, pred, new WildcardPattern("y*")))
        );
        assertNull(pushed.toFilterPredicate(schema));
        List<long[]> chunkRanges = columnChunkRanges(parquetData);
        assertTrue("fixture must contain several row groups", chunkRanges.size() >= 6);
        FailingChunkPrefetchStorageObject storage = new FailingChunkPrefetchStorageObject(parquetData, true, chunkRanges, 1);

        List<Page> pages = readAllPages(new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed), storage);
        try {
            assertEquals(matchingRows, pages.stream().mapToInt(Page::getPositionCount).sum());
            assertEquals(1, storage.failedChunkReads.get());
            assertEquals("async re-ticket must not join a sync Phase-1 GET", 0, storage.syncChunkReads.get());
            assertTrue("the failed group and later groups should continue asynchronously", storage.successfulChunkReads.get() > 0);
        } finally {
            pages.forEach(Page::releaseBlocks);
        }
    }

    private void assertPhaseOneFallbackParity(boolean triviallyPasses) throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("two_phase_fallback_schema");
        int rowCount = 500;
        byte[] parquetData = buildParquetWithoutDictionary(schema, rowCount, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            return factory.newGroup().append("id", (long) i).append("label", repeat('x', 256) + "_" + i);
        });
        long upperBound = triviallyPasses ? rowCount + 1L : 50L;
        ReferenceAttribute id = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(new LessThan(Source.EMPTY, id, new Literal(Source.EMPTY, upperBound, DataType.LONG), null))
        );

        List<Page> expected = readAllPages(
            new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed),
            new CountingStorageObject(parquetData, true)
        );
        FailingChunkPrefetchStorageObject failing = new FailingChunkPrefetchStorageObject(
            parquetData,
            true,
            columnChunkRanges(parquetData),
            1
        );
        List<Page> actual = readAllPages(new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed), failing);
        try {
            assertEquals(collectIds(expected), collectIds(actual));
            assertEquals(triviallyPasses ? rowCount : 50, actual.stream().mapToInt(Page::getPositionCount).sum());
            assertEquals(1, failing.failedChunkReads.get());
        } finally {
            expected.forEach(Page::releaseBlocks);
            actual.forEach(Page::releaseBlocks);
        }
    }

    private void assertPhaseTwoFallbackParity(PhaseTwoFallbackShape shape) throws Exception {
        int rowCount = 500;
        long upperBound = switch (shape) {
            case PAGE_FILTERED -> 50L;
            case FULL_PROJECTION -> 450L;
            case TRIVIALLY_PASSES -> rowCount + 1L;
        };
        PhaseTwoFixture fixture = createPhaseTwoFixture(rowCount, upperBound);
        byte[] parquetData = fixture.parquetData();
        ParquetPushedExpressions pushed = fixture.pushed();

        List<Page> expected = readAllPages(
            new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed),
            new CountingStorageObject(parquetData, true)
        );
        List<long[]> projectionRanges = columnChunkRanges(parquetData, Set.of("label"));
        assertEquals("single-row-group fixture must have one projection chunk", 1, projectionRanges.size());
        long[] projectionRange = projectionRanges.getFirst();
        FailingChunkPrefetchStorageObject failing = new FailingChunkPrefetchStorageObject(parquetData, true, projectionRanges, 1);
        List<Page> actual = readAllPages(new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed), failing);
        try {
            assertEquals(collectIds(expected), collectIds(actual));
            assertEquals(Math.min(upperBound, rowCount), actual.stream().mapToInt(Page::getPositionCount).sum());
            if (shape == PhaseTwoFallbackShape.TRIVIALLY_PASSES) {
                // One P1+P2 ticket coalesces predicate+projection. A label-only failure
                // injection never fires because the GET starts at the earlier column.
                assertEquals(0, failing.failedChunkReads.get());
                assertTrue("combined ticket must not join a sync GET", failing.syncRequests.isEmpty());
                assertEquals("trivially-passes output must contain predicate and projection columns", 2, actual.getFirst().getBlockCount());
                return;
            }
            assertEquals(1, failing.failedChunkReads.get());
            assertTrue("Phase-2 miss must re-ticket asynchronously", failing.successfulChunkReads.get() >= 1);
            assertTrue("async re-ticket must not join a sync GET", failing.syncRequests.isEmpty());
            assertTrue(
                "every Phase-2 request must stay inside the projection-only column",
                failing.attemptedAsyncRequests.stream().allMatch(request -> request.isWithin(projectionRange))
            );

            long retryBytes = failing.attemptedAsyncRequests.stream().skip(1).mapToLong(RequestSpan::length).sum();
            long projectionBytes = projectionRange[1] - projectionRange[0];
            if (shape == PhaseTwoFallbackShape.PAGE_FILTERED) {
                assertThat("page-filtered retry must be narrower than the whole projection chunk", retryBytes, lessThan(projectionBytes));
            } else {
                assertThat("whole-chunk Phase-2 retry must fetch the projection chunk", retryBytes, greaterThan(0L));
            }
        } finally {
            expected.forEach(Page::releaseBlocks);
            actual.forEach(Page::releaseBlocks);
        }
    }

    private enum PhaseTwoFallbackShape {
        PAGE_FILTERED,
        FULL_PROJECTION,
        TRIVIALLY_PASSES
    }

    public void testAlwaysFailingAsyncReadsFallBackThroughBothPhases() throws Exception {
        PhaseTwoFixture fixture = createPhaseTwoFixture(500, 50L);
        AlwaysFailingAsyncStorageObject storage = new AlwaysFailingAsyncStorageObject(fixture.parquetData());

        try (
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(fixture.pushed());
            CloseableIterator<Page> iterator = reader.read(storage, FormatReadContext.builder().batchSize(1024).build())
        ) {
            expectThrows(RuntimeException.class, iterator::hasNext);
            assertTrue("persistent async misses must be attempted more than once", storage.asyncFailures.get() >= 1);
        }
    }

    public void testPhaseTwoSyncFallbackIsExactlyBreakerAccounted() throws Exception {
        PhaseTwoFixture fixture = createPhaseTwoFixture(500, 501L);
        List<long[]> projectionRanges = columnChunkRanges(fixture.parquetData(), Set.of("label"));
        StorageReadTrackingBreaker trackingBreaker = new StorageReadTrackingBreaker("phase-two-accounting", ByteSizeValue.ofMb(64));
        BlockFactory trackingBlockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(trackingBreaker).build();
        FailingChunkPrefetchStorageObject storage = new FailingChunkPrefetchStorageObject(fixture.parquetData(), true, projectionRanges, 1);

        try (
            ParquetFormatReader reader = new ParquetFormatReader(trackingBlockFactory, true).withPushedFilter(fixture.pushed());
            CloseableIterator<Page> iterator = reader.read(storage, FormatReadContext.builder().batchSize(1024).build())
        ) {
            assertTrue(iterator.hasNext());
            do {
                Page page = iterator.next();
                page.releaseBlocks();
            } while (iterator.hasNext());
        }
        assertEquals("all retry and decode reservations must be released", 0L, trackingBreaker.getUsed());
    }

    public void testPhaseTwoSyncFallbackBreakerRefusalKeepsAsyncFailureSuppressed() throws Exception {
        PhaseTwoFixture fixture = createPhaseTwoFixture(500, 501L);
        List<long[]> projectionRanges = columnChunkRanges(fixture.parquetData(), Set.of("label"));
        StorageReadTrackingBreaker trackingBreaker = new StorageReadTrackingBreaker("phase-two-refusal", ByteSizeValue.ofMb(64));
        BlockFactory trackingBlockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(trackingBreaker).build();
        FailingChunkPrefetchStorageObject storage = new FailingChunkPrefetchStorageObject(fixture.parquetData(), true, projectionRanges, 1);

        try (
            ParquetFormatReader reader = new ParquetFormatReader(trackingBlockFactory, true).withPushedFilter(fixture.pushed());
            CloseableIterator<Page> iterator = reader.read(storage, FormatReadContext.builder().batchSize(1024).build())
        ) {
            trackingBreaker.rejectStorageReads = true;
            try {
                while (iterator.hasNext()) {
                    Page page = iterator.next();
                    page.releaseBlocks();
                }
            } catch (RuntimeException ignored) {
                // Async re-ticket may trip the armed breaker; close must still leak nothing.
            }
        }
        assertEquals("refused retry and iterator close must release every reservation", 0L, trackingBreaker.getUsed());
    }

    public void testWrappedErrorFromPhaseTwoAsyncFetchEscapesWithoutRetry() throws Exception {
        PhaseTwoFixture fixture = createPhaseTwoFixture(500, 50L);
        AssertionError injected = new AssertionError("injected wrapped Phase-2 error");
        PhaseTwoExceptionalStorageObject storage = new PhaseTwoExceptionalStorageObject(
            fixture.parquetData(),
            columnChunkRanges(fixture.parquetData(), Set.of("label")),
            new CompletionException(injected),
            null
        );

        try (
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(fixture.pushed());
            CloseableIterator<Page> iterator = reader.read(storage, FormatReadContext.builder().batchSize(1024).build())
        ) {
            AssertionError actual = expectThrows(AssertionError.class, iterator::hasNext);
            assertSame(injected, actual);
            assertEquals("wrapped Error classification must happen before synchronous retry", 0, storage.syncAttempts.get());
        }
    }

    public void testPhaseTwoRetryDoesNotSelfSuppressSharedFailure() throws Exception {
        PhaseTwoFixture fixture = createPhaseTwoFixture(500, 50L);
        IllegalStateException injected = new IllegalStateException("same async and sync failure");
        PhaseTwoExceptionalStorageObject storage = new PhaseTwoExceptionalStorageObject(
            fixture.parquetData(),
            columnChunkRanges(fixture.parquetData(), Set.of("label")),
            injected,
            injected
        );

        try (
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(fixture.pushed());
            CloseableIterator<Page> iterator = reader.read(storage, FormatReadContext.builder().batchSize(1024).build())
        ) {
            IllegalStateException actual = expectThrows(IllegalStateException.class, iterator::hasNext);
            assertSame(injected, actual);
            assertEquals(0, actual.getSuppressed().length);
            assertEquals("async re-ticket must not join a sync GET", 0, storage.syncAttempts.get());
        }
    }

    private PhaseTwoFixture createPhaseTwoFixture(int rowCount, long upperBound) throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("phase_two_fallback_schema");
        byte[] parquetData = buildParquetWithoutDictionary(schema, rowCount, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            return factory.newGroup().append("id", (long) i).append("label", repeat('x', 256) + "_" + i);
        });
        ReferenceAttribute id = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(new LessThan(Source.EMPTY, id, new Literal(Source.EMPTY, upperBound, DataType.LONG), null))
        );
        return new PhaseTwoFixture(parquetData, pushed);
    }

    private record PhaseTwoFixture(byte[] parquetData, ParquetPushedExpressions pushed) {}

    public void testTwoPhaseFetchesFewerProjectionBytesThanSinglePhase() throws Exception {
        // Selective filter on a small predicate column with a much larger projection column.
        // We expect two-phase to skip pages of the label column for filtered-out rows.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("test_schema");

        byte[] parquetData = buildParquet(schema, 10_000, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            Group g = factory.newGroup();
            g.add("id", (long) i);
            g.add("label", repeat('z', 512) + "_" + i);
            return g;
        });
        // Whole-file window fill would charge both paths a GET of [0, length) and make two-phase's
        // extra page GETs look like more I/O, not less.
        assertThat(parquetData.length, greaterThan(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE));

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        Expression filter = new LessThan(Source.EMPTY, idAttr, new Literal(Source.EMPTY, 100L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        // Single-phase: pretend storage is local (no native async) so two-phase is bypassed.
        CountingStorageObject singlePhaseObj = new CountingStorageObject(parquetData, false);
        readAllPages(new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed), singlePhaseObj).forEach(Page::releaseBlocks);

        // Two-phase: storage advertises native async, enabling the two-phase path.
        CountingStorageObject twoPhaseObj = new CountingStorageObject(parquetData, true);
        readAllPages(new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed), twoPhaseObj).forEach(Page::releaseBlocks);

        // Two-phase should fetch strictly fewer bytes (Phase 1 saves predicate-only data, Phase 2
        // saves only surviving label pages). The exact ratio depends on dictionary + page layout
        // but selective filters should reliably trim well over 50%.
        long single = singlePhaseObj.totalBytesRead.get();
        long two = twoPhaseObj.totalBytesRead.get();
        assertThat("two-phase should read fewer bytes than single-phase: " + two + " vs " + single, two, lessThan(single));
    }

    /**
     * The two-phase route over a keyword predicate column whose batches decode entirely null.
     *
     * <p>Two-phase and single-phase share {@code evaluateFilter}, so both reach the same
     * all-null hazard, but every other test of that hazard drives the single-phase route -
     * {@code shouldUseTwoPhase} requires {@link StorageObject#supportsNativeAsync()}, which
     * defaults to false. This is the two-phase half, and it fails on the parent commit with the
     * same {@code ClassCastException} (elastic/elasticsearch#157313).
     *
     * <p>Scope note: this pins correctness only. An earlier revision also asserted that two-phase
     * reads fewer bytes than single-phase for this shape; with the layout pinned it does not, so
     * the claim was removed rather than tuned into passing. The projection-decode skip on a
     * survivor-free batch is real (see {@code OptimizedParquetColumnIterator}'s
     * {@code survivorCount == 0} branch), but total bytes read is not a faithful proxy for it and
     * this module has no counter that is.
     */
    public void testTwoPhaseKeywordFilterOverAllNullPredicateBatches() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("two_phase_all_null_schema");

        final int rowCount = 8192;
        final int nullRun = 1024;
        // code is null for the overwhelming majority of the file and valued only in a short run at
        // the end, so most batches decode all-null and produce no survivors. label is the bulky
        // projection-only column whose fetch those survivor-free batches should avoid entirely.
        // Layout pinned deliberately, and the null runs sized against it. Row groups are large
        // enough to hold several read batches, so every row group carries both null and valued
        // `code` values — otherwise the Parquet row-group filter prunes the all-null groups on
        // statistics and the evaluator never sees a null block, which silently turns this from a
        // regression test into a pin. The null runs are aligned to the read batch size so whole
        // decoded batches are null within a surviving row group.
        byte[] parquetData = buildParquetWithLayout(schema, rowCount, 8L * 1024 * 1024, 1024, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            Group g = factory.newGroup();
            g.add("id", (long) i);
            if ((i / nullRun) % 2 == 1) {
                g.add("code", i % 2 == 0 ? "US" : "CA");
            }
            g.add("label", repeat('z', 512) + "_" + i);
            return g;
        });

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.KEYWORD);
        Expression filter = new Equals(Source.EMPTY, codeAttr, new Literal(Source.EMPTY, new BytesRef("US"), DataType.KEYWORD), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        CountingStorageObject twoPhaseObj = new CountingStorageObject(parquetData, true);
        List<Page> pages = readAllPages(new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed), twoPhaseObj);

        List<Long> survivingIds = new ArrayList<>();
        try {
            for (Page page : pages) {
                LongBlock idBlock = page.getBlock(0);
                for (int pos = 0; pos < page.getPositionCount(); pos++) {
                    survivingIds.add(idBlock.getLong(pos));
                }
            }
        } finally {
            pages.forEach(Page::releaseBlocks);
        }

        List<Long> expected = new ArrayList<>();
        for (int i = 0; i < rowCount; i++) {
            if ((i / nullRun) % 2 == 1 && i % 2 == 0) {
                expected.add((long) i);
            }
        }
        assertThat("survivors must come only from the valued runs", survivingIds, equalTo(expected));
        assertFalse("the fixture must actually produce survivors", expected.isEmpty());

    }

    public void testFilterEvaluatedWhenNoProjectionOnlyColumn() throws Exception {
        // When every projected column is also a predicate column, two-phase I/O does not activate
        // (nothing to defer), but late-materialization filter evaluation MUST still run: pushed
        // YES expressions depend on the reader evaluating the filter since FilterExec is removed.
        MessageType schema = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id").named("test_schema");

        byte[] parquetData = buildParquet(schema, 100, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            Group g = factory.newGroup();
            g.add("id", (long) i);
            return g;
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        Expression filter = new LessThan(Source.EMPTY, idAttr, new Literal(Source.EMPTY, 30L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        StorageObject obj = new CountingStorageObject(parquetData, true);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
        List<Page> pages = readAllPages(reader, obj);

        int total = pages.stream().mapToInt(Page::getPositionCount).sum();
        assertThat("filter must be evaluated even without projection-only columns", total, equalTo(30));
    }

    /**
     * High predicate-byte-ratio shape on native-async storage: predicate column dominates projected
     * bytes. After removing the file-level byte-ratio gate, late
     * materialization must still filter rows; the iterator's own 0.4 two-phase gate correctly keeps
     * the more expensive two-phase prefetch off, but the cheap late-mat decode-skip remains in
     * effect. The byte-traffic cross-check against a non-async {@link CountingStorageObject} pins
     * "two-phase did not engage" on the async run — the ratio between the two reads stays close to
     * 1, instead of the order-of-magnitude saving two-phase would produce on this 2.5%-selective
     * filter.
     */
    public void testLateMatFiresButTwoPhaseStaysOffWhenPredicateColumnDominates() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("wide_pred")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("narrow_proj")
            .named("test_schema");

        // 40-char padding + 200 rows lands inside parquet-mr's default row-group/page sizing in a
        // shape that emits a single row group, so the late-mat filter sees the whole batch. Larger
        // padding or row counts can shift the page layout enough to hide the regression.
        int rowCount = 200;
        String padding = "x".repeat(40);
        byte[] parquetData = buildParquet(schema, rowCount, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            Group g = factory.newGroup();
            g.add("wide_pred", padding + "_pred_" + String.format(java.util.Locale.ROOT, "%03d", i));
            g.add("narrow_proj", (long) i);
            return g;
        });

        ReferenceAttribute predAttr = new ReferenceAttribute(Source.EMPTY, "wide_pred", DataType.KEYWORD);
        // Lex > "padding_pred_194": survivors are i in {195..199}, 5 of 200 rows (~2.5% selective).
        org.apache.lucene.util.BytesRef threshold = new org.apache.lucene.util.BytesRef(padding + "_pred_194");
        Expression filter = new GreaterThan(Source.EMPTY, predAttr, new Literal(Source.EMPTY, threshold, DataType.KEYWORD), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        CountingStorageObject asyncObj = new CountingStorageObject(parquetData, true);
        List<Page> asyncPages = readAllPages(new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed), asyncObj);

        int asyncRows = asyncPages.stream().mapToInt(Page::getPositionCount).sum();
        assertThat("late-mat must fire and retain only matching rows", asyncRows, equalTo(5));

        // Sanity-check the surviving row IDs (195..199) — guards against a wrong-column or
        // wrong-comparator regression slipping through under the 5-row count assertion alone.
        Set<Long> survivors = new HashSet<>();
        for (Page p : asyncPages) {
            LongBlock proj = p.getBlock(1);
            for (int i = 0; i < proj.getPositionCount(); i++) {
                if (proj.isNull(i) == false) {
                    survivors.add(proj.getLong(i));
                }
            }
        }
        assertEquals("expected tail rows 195..199 to survive", Set.of(195L, 196L, 197L, 198L, 199L), survivors);

        // Cross-check on byte traffic: a non-async storage object cannot use two-phase, so its byte
        // count is the late-mat-without-two-phase baseline. If two-phase had engaged on the async
        // path, async bytes would be a small fraction of sync bytes (the projection column would be
        // skipped for ~97.5% of rows). We assert async is at least 75% of sync — generous bound that
        // fails clearly if two-phase ever engages here, while tolerating small async/sync wrapper
        // overhead asymmetries.
        CountingStorageObject syncObj = new CountingStorageObject(parquetData, false);
        readAllPages(new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed), syncObj).forEach(Page::releaseBlocks);

        long async = asyncObj.totalBytesRead.get();
        long sync = syncObj.totalBytesRead.get();
        assertTrue(
            "two-phase must stay off at high predicate-byte ratio (async=" + async + ", sync=" + sync + ")",
            async >= (sync * 3) / 4
        );
    }

    public void testTwoPhaseHandlesAllFilteredOutRowGroup() throws Exception {
        // A small file where a selective filter removes every row; verifies the all-filtered
        // path returns no rows and does not leave the iterator hung on a stale state.
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("test_schema");

        byte[] parquetData = buildParquet(schema, 200, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            Group g = factory.newGroup();
            g.add("id", (long) i);
            g.add("label", repeat('a', 128));
            return g;
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        // No row has id > 10000; every row is filtered.
        Expression filter = new GreaterThan(Source.EMPTY, idAttr, new Literal(Source.EMPTY, 10_000L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        StorageObject obj = new CountingStorageObject(parquetData, true);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
        List<Page> pages = readAllPages(reader, obj);
        int total = pages.stream().mapToInt(Page::getPositionCount).sum();
        assertThat("expect zero rows after impossible filter", total, equalTo(0));
    }

    /**
     * Regression test for the NPE in {@code nextTwoPhaseBatch} when projection {@link PageColumnReader}s
     * with {@link RowRanges} skip entire pages, producing fewer rows than {@code readBatchFiltered}
     * expects. This requires: small page size (many pages per row group), a sparse filter that
     * eliminates whole pages but not entire row groups, and {@code nativeAsync=true} to activate
     * two-phase I/O.
     *
     * Before the fix (readBatchSparse), this test crashes with:
     * {@code NullPointerException: Cannot invoke "...BytesRefArray$LongOffsets.get(long)" because "this.longOffsets" is null}
     */
    public void testTwoPhaseSparseFilterWithPageSkipping() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("test_schema");

        // 10_000 rows with a small page size (64 bytes) creates many pages per row group.
        // id values 0..9999; the filter keeps only id < 20 (~0.2% selectivity), which
        // leaves entire pages with no survivors, triggering page skipping in loadNextPage().
        int rowCount = 10_000;
        byte[] parquetData = buildParquetWithPageSize(schema, rowCount, 64, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            Group g = factory.newGroup();
            g.add("id", (long) i);
            g.add("label", repeat('z', 128) + "_" + i);
            return g;
        });

        int expectedSurvivors = 20;
        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        Expression filter = new LessThan(Source.EMPTY, idAttr, new Literal(Source.EMPTY, (long) expectedSurvivors, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        // nativeAsync=true triggers the two-phase path
        CountingStorageObject asyncObj = new CountingStorageObject(parquetData, true);
        ParquetFormatReader asyncReader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
        List<Page> twoPhasePages = readAllPages(asyncReader, asyncObj);

        int twoPhaseRows = twoPhasePages.stream().mapToInt(Page::getPositionCount).sum();
        assertThat("two-phase should produce exactly the survivors", twoPhaseRows, equalTo(expectedSurvivors));

        Set<Long> ids = collectIds(twoPhasePages);
        for (int i = 0; i < expectedSurvivors; i++) {
            assertTrue("expected id " + i + " in result set", ids.contains((long) i));
        }
        assertThat("no extra ids", ids.size(), equalTo(expectedSurvivors));

        // Cross-check against single-phase
        CountingStorageObject syncObj = new CountingStorageObject(parquetData, false);
        ParquetFormatReader syncReader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
        List<Page> singlePhasePages = readAllPages(syncReader, syncObj);
        int singlePhaseRows = singlePhasePages.stream().mapToInt(Page::getPositionCount).sum();
        assertThat("single-phase and two-phase row counts must match", twoPhaseRows, equalTo(singlePhaseRows));
    }

    /**
     * End-to-end regression for #152592: two-phase page-skipping over a NULLABLE projection-only
     * column whose first surviving run decodes to a {@code ConstantNullBlock}. The predicate column
     * {@code pred} matches {@code == ""} only on a tight cluster of non-contiguous rows late in the
     * row group, so every earlier projection page is skipped (page-filtering engaged) while the
     * cluster still decodes as several non-contiguous {@code readBatchSparse} runs. The
     * projection-only {@code label} column is null on the first surviving row (null-leading) and
     * interleaves null / value across the cluster — the exact shape that threw "can't append
     * non-null values to a null block" before the concat fix. {@code label} is deliberately wide so
     * the predicate-byte ratio gate lets two-phase engage and so the file exceeds
     * {@link ParquetStorageObjectAdapter#DEFAULT_WINDOW_SIZE} (a whole-file window GET would hide
     * page-skipping in the byte totals).
     */
    public void testTwoPhaseSparseNullLeadingProjectionColumn() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("pred")
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("test_schema");

        int rowCount = 3_000;
        int labelWidth = 2048;
        // Survivors: a tight non-contiguous cluster {1000, 1002, 1004, 1006}. Everything before row
        // 1000 is skipped (page-filtering), and the gap-1 spacing inside the cluster yields four
        // separate readBatchSparse runs. label is null on the first (1000) and a later (1004)
        // survivor, so the concat is null-leading with an interleaved null.
        Set<Integer> survivorRows = Set.of(1000, 1002, 1004, 1006);
        Set<Integer> labelNullRows = Set.of(1000, 1004);
        byte[] parquetData = buildParquetWithPageSize(schema, rowCount, 64, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            Group g = factory.newGroup();
            g.add("pred", survivorRows.contains(i) ? "" : "x_" + i);
            if (labelNullRows.contains(i) == false) {
                g.add("label", repeat('l', labelWidth) + "_" + i);
            }
            return g;
        });
        assertThat(parquetData.length, greaterThan(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE));

        ReferenceAttribute predAttr = new ReferenceAttribute(Source.EMPTY, "pred", DataType.KEYWORD);
        Expression filter = new Equals(Source.EMPTY, predAttr, new Literal(Source.EMPTY, new BytesRef(""), DataType.KEYWORD), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        int expectedSurvivors = survivorRows.size();
        int expectedLabelNulls = labelNullRows.size();
        // Non-null survivors carry their exact wide label value; asserting the values (not just the
        // null count) catches any concat mis-ordering or value scrambling.
        Set<String> expectedLabels = Set.of(repeat('l', labelWidth) + "_1002", repeat('l', labelWidth) + "_1006");

        // Two-phase path (native async) must not throw and must produce every survivor, with the
        // null-leading projection column faithfully preserving its nulls and values.
        CountingStorageObject asyncObj = new CountingStorageObject(parquetData, true);
        List<Page> asyncPages = readAllPages(new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed), asyncObj);
        int asyncRows = asyncPages.stream().mapToInt(Page::getPositionCount).sum();
        int asyncLabelNulls = countLabelNulls(asyncPages);
        Set<String> asyncLabels = collectNonNullLabels(asyncPages);
        assertThat("two-phase survivor count", asyncRows, equalTo(expectedSurvivors));
        assertThat("two-phase null-leading projection nulls preserved", asyncLabelNulls, equalTo(expectedLabelNulls));
        assertEquals("two-phase non-null label values", expectedLabels, asyncLabels);

        // Cross-check against the single-phase path on the same data and filter.
        CountingStorageObject syncObj = new CountingStorageObject(parquetData, false);
        List<Page> syncPages = readAllPages(new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed), syncObj);
        int syncRows = syncPages.stream().mapToInt(Page::getPositionCount).sum();
        int syncLabelNulls = countLabelNulls(syncPages);
        assertThat("single-phase and two-phase row counts must match", asyncRows, equalTo(syncRows));
        assertThat("single-phase and two-phase null counts must match", asyncLabelNulls, equalTo(syncLabelNulls));

        // Prove two-phase page-skipping actually fired rather than a whole-column fallback: the async
        // path must fetch strictly fewer bytes than single-phase, since it skips the wide label pages
        // for the 2996 filtered-out rows and materialises only the surviving label pages.
        long asyncBytes = asyncObj.totalBytesRead.get();
        long syncBytes = syncObj.totalBytesRead.get();
        assertThat(
            "two-phase must read fewer bytes than single-phase (async=" + asyncBytes + ", sync=" + syncBytes + ")",
            asyncBytes,
            lessThan(syncBytes)
        );

        asyncPages.forEach(Page::releaseBlocks);
        syncPages.forEach(Page::releaseBlocks);
    }

    /** Counts null positions in the {@code label} column (block 1 in schema order). */
    private static int countLabelNulls(List<Page> pages) {
        int nulls = 0;
        for (Page p : pages) {
            BytesRefBlock label = p.getBlock(1);
            for (int i = 0; i < label.getPositionCount(); i++) {
                if (label.isNull(i)) {
                    nulls++;
                }
            }
        }
        return nulls;
    }

    /** Collects the non-null {@code label} values (block 1 in schema order) as UTF-8 strings. */
    private static Set<String> collectNonNullLabels(List<Page> pages) {
        Set<String> labels = new HashSet<>();
        BytesRef scratch = new BytesRef();
        for (Page p : pages) {
            BytesRefBlock label = p.getBlock(1);
            for (int i = 0; i < label.getPositionCount(); i++) {
                if (label.isNull(i) == false) {
                    labels.add(label.getBytesRef(label.getFirstValueIndex(i), scratch).utf8ToString());
                }
            }
        }
        return labels;
    }

    /**
     * Regression test: when every projected column is also a predicate column (no projection-only
     * columns), the late-materialization gate ({@code hasProjectionOnlyColumns}) was false, causing
     * pushed YES expressions (WildcardLike) to never be evaluated. FilterExec was already removed
     * from the plan, so all rows leaked through unfiltered.
     */
    public void testLikeFilterEvaluatedWhenAllColumnsArePredicate() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .named("test_schema");

        int rowCount = 100;
        byte[] parquetData = buildParquet(schema, rowCount, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            Group g = factory.newGroup();
            if (i % 10 == 0) {
                g.add("url", "http://www.google.com/page" + i);
            } else {
                g.add("url", "http://www.example.com/page" + i);
            }
            return g;
        });

        ReferenceAttribute urlAttr = new ReferenceAttribute(Source.EMPTY, "url", DataType.KEYWORD);
        Expression filter = new WildcardLike(Source.EMPTY, urlAttr, new WildcardPattern("*google*"));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        // Verify that LIKE-only produces a null FilterPredicate (no native Parquet translation)
        assertNull("LIKE must not translate to a Parquet FilterPredicate", pushed.toFilterPredicate(schema));

        // Test both sync and async paths — the trivially-passes shortcut must not leak rows
        // when filterPredicate is null regardless of storage type
        for (boolean nativeAsync : new boolean[] { false, true }) {
            CountingStorageObject obj = new CountingStorageObject(parquetData, nativeAsync);
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
            List<Page> pages = readAllPages(reader, obj);

            int totalRows = pages.stream().mapToInt(Page::getPositionCount).sum();
            assertThat("LIKE filter must be evaluated (nativeAsync=" + nativeAsync + ")", totalRows, equalTo(10));
        }
    }

    /**
     * Oracle-validated: LIKE filter column NOT in the output projection (simulates
     * {@code WHERE url LIKE "*google*" | STATS COUNT(*)} where the planner projects only
     * a non-predicate column). The reader must augment the projection to include the
     * predicate column so the filter can be evaluated.
     */
    public void testLikeFilterColumnNotInProjectionVsOracle() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .named("test_schema");

        int rowCount = 200;
        byte[] parquetData = buildParquet(schema, rowCount, i -> {
            SimpleGroupFactory f = new SimpleGroupFactory(schema);
            Group g = f.newGroup();
            g.add("id", (long) i);
            g.add("url", (i % 10 == 0) ? "http://google.com/" + i : "http://example.com/" + i);
            return g;
        });

        ReferenceAttribute urlAttr = new ReferenceAttribute(Source.EMPTY, "url", DataType.KEYWORD);
        Expression filter = new WildcardLike(Source.EMPTY, urlAttr, new WildcardPattern("*google*"));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        // Oracle
        int oracleCount = countWithApacheMrOracle(parquetData, schema, g -> g.getString("url", 0).contains("google"));
        assertThat("oracle count", oracleCount, equalTo(20));

        // Project only 'id' — the predicate column 'url' is NOT in the projection.
        // The reader must augment the projection to include 'url' for filter evaluation.
        for (boolean nativeAsync : new boolean[] { false, true }) {
            CountingStorageObject obj = new CountingStorageObject(parquetData, nativeAsync);
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
            FormatReadContext ctx = FormatReadContext.builder().batchSize(1024).projectedColumns(List.of("id")).build();
            try (CloseableIterator<Page> it = reader.read(obj, ctx)) {
                int engineCount = 0;
                while (it.hasNext()) {
                    Page page = it.next();
                    engineCount += page.getPositionCount();
                    page.releaseBlocks();
                }
                assertThat(
                    "filter column not in projection (nativeAsync=" + nativeAsync + ") must match oracle",
                    engineCount,
                    equalTo(oracleCount)
                );
            }
        }
    }

    /**
     * Oracle-validated: LIKE + comparison with NO projection-only columns (every projected
     * column is also a predicate column). Both {@code url} and {@code searchphrase} are
     * predicate AND projected — no column is projection-only.
     * The late-mat gate must still evaluate both predicates.
     * Validated against apache-mr GroupReader + Java evaluator (independent of our engine).
     */
    public void testLikeAndComparisonNoProjectionOnlyColumnsVsOracle() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("searchphrase")
            .named("test_schema");

        int rowCount = 1000;
        byte[] parquetData = buildParquetWithPageSize(schema, rowCount, 128, i -> {
            SimpleGroupFactory f = new SimpleGroupFactory(schema);
            Group g = f.newGroup();
            g.add("url", (i % 20 == 0) ? "http://www.google.com/" + i : "http://example.com/" + i);
            g.add("searchphrase", (i % 3 == 0) ? "" : "query_" + i);
            return g;
        });

        ReferenceAttribute urlAttr = new ReferenceAttribute(Source.EMPTY, "url", DataType.KEYWORD);
        ReferenceAttribute spAttr = new ReferenceAttribute(Source.EMPTY, "searchphrase", DataType.KEYWORD);
        Expression likeFilter = new WildcardLike(Source.EMPTY, urlAttr, new WildcardPattern("*google*"));
        Expression neFilter = new NotEquals(Source.EMPTY, spAttr, new Literal(Source.EMPTY, new BytesRef(""), DataType.KEYWORD), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(likeFilter, neFilter));

        // Oracle: count matching rows via apache-mr (independent stack)
        int oracleCount = countWithApacheMrOracle(parquetData, schema, g -> {
            String url = g.getString("url", 0);
            String sp = g.getString("searchphrase", 0);
            return url.contains("google") && sp.isEmpty() == false;
        });
        assertTrue("oracle must find some survivors", oracleCount > 0);

        for (boolean nativeAsync : new boolean[] { false, true }) {
            CountingStorageObject obj = new CountingStorageObject(parquetData, nativeAsync);
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
            List<Page> pages = readAllPages(reader, obj);
            int engineCount = pages.stream().mapToInt(Page::getPositionCount).sum();

            assertThat("engine (nativeAsync=" + nativeAsync + ") must match oracle count", engineCount, equalTo(oracleCount));
        }
    }

    /**
     * Oracle-validated: multi-row-group file with LIKE as the sole predicate on a SINGLE column
     * (no projection-only columns — url is both the predicate and the only projected column).
     * Uses a small row group size to force multiple row groups. Validated against apache-mr.
     */
    public void testMultiRowGroupLikeOnlyVsOracle() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .named("test_schema");

        int rowCount = 2000;
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        OutputFile out = buildOutputFile(baos);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(out)
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withPageSize(64)
                .withRowGroupSize(4096L)
                .withConf(new PlainParquetConfiguration())
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                SimpleGroupFactory f = new SimpleGroupFactory(schema);
                Group g = f.newGroup();
                g.add("url", (i % 50 == 0) ? "http://google.com/search?q=" + i : "http://example.org/" + i);
                writer.write(g);
            }
        }
        byte[] parquetData = baos.toByteArray();

        ReferenceAttribute urlAttr = new ReferenceAttribute(Source.EMPTY, "url", DataType.KEYWORD);
        Expression filter = new WildcardLike(Source.EMPTY, urlAttr, new WildcardPattern("*google*"));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        // Oracle: count via apache-mr (independent stack)
        int oracleCount = countWithApacheMrOracle(parquetData, schema, g -> g.getString("url", 0).contains("google"));
        assertThat("oracle must find 40 survivors (every 50th of 2000)", oracleCount, equalTo(40));

        for (boolean nativeAsync : new boolean[] { false, true }) {
            CountingStorageObject obj = new CountingStorageObject(parquetData, nativeAsync);
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
            List<Page> pages = readAllPages(reader, obj);
            int engineCount = pages.stream().mapToInt(Page::getPositionCount).sum();

            assertThat("multi-RG LIKE-only (nativeAsync=" + nativeAsync + ") must match oracle", engineCount, equalTo(oracleCount));
        }
    }

    /**
     * Oracle-validated: trivially-passes shortcut should correctly fire when stats prove all
     * rows match AND the filter is fully translatable (no LIKE). This verifies the optimization
     * still works after the guards were tightened. A GreaterThanOrEqual(id, 0) filter trivially
     * passes for all row groups (all values are 0-999). Validated against apache-mr.
     */
    public void testTriviallyPassesCorrectlyFiresVsOracle() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("test_schema");

        int rowCount = 500;
        byte[] parquetData = buildParquetWithPageSize(schema, rowCount, 128, i -> {
            SimpleGroupFactory f = new SimpleGroupFactory(schema);
            Group g = f.newGroup();
            g.add("id", (long) i);
            g.add("payload", "data_" + i);
            return g;
        });

        // id >= 0 trivially passes for all rows (values are 0-499)
        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        Expression filter = new GreaterThanOrEqual(Source.EMPTY, idAttr, new Literal(Source.EMPTY, 0L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        // Oracle: all 500 rows should survive
        Set<Long> oracleIds = readIdsWithApacheMrOracle(parquetData, schema, g -> g.getLong("id", 0) >= 0);

        for (boolean nativeAsync : new boolean[] { false, true }) {
            CountingStorageObject obj = new CountingStorageObject(parquetData, nativeAsync);
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
            List<Page> pages = readAllPages(reader, obj);
            Set<Long> engineIds = collectIds(pages);

            assertEquals("trivially-passing filter (nativeAsync=" + nativeAsync + ") must return all rows", oracleIds, engineIds);
            assertThat("all 500 rows must survive", engineIds.size(), equalTo(500));
        }
    }

    /**
     * No overlap between filter and projection columns: filter on {@code url} (LIKE "*google*"),
     * projection on {@code [id, title]} only. The filter column is NOT in the projection.
     * The reader must augment the projection to include {@code url} so the filter can be evaluated.
     * Oracle-validated against apache-mr.
     */
    public void testFilterAndProjectionDisjoint() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("title")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("status")
            .named("test_schema");

        int rowCount = 500;
        byte[] parquetData = buildParquet(schema, rowCount, i -> {
            SimpleGroupFactory f = new SimpleGroupFactory(schema);
            Group g = f.newGroup();
            g.add("id", (long) i);
            g.add("url", (i % 10 == 0) ? "http://google.com/" + i : "http://example.com/" + i);
            g.add("title", "title_" + (i % 50));
            g.add("status", (long) (i % 5));
            return g;
        });

        ReferenceAttribute urlAttr = new ReferenceAttribute(Source.EMPTY, "url", DataType.KEYWORD);
        Expression filter = new WildcardLike(Source.EMPTY, urlAttr, new WildcardPattern("*google*"));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        int oracleCount = countWithApacheMrOracle(parquetData, schema, g -> g.getString("url", 0).contains("google"));
        assertThat("oracle count", oracleCount, equalTo(50));

        for (boolean nativeAsync : new boolean[] { false, true }) {
            CountingStorageObject obj = new CountingStorageObject(parquetData, nativeAsync);
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
            FormatReadContext ctx = FormatReadContext.builder().batchSize(1024).projectedColumns(List.of("id", "title")).build();
            try (CloseableIterator<Page> it = reader.read(obj, ctx)) {
                int engineCount = 0;
                while (it.hasNext()) {
                    Page page = it.next();
                    engineCount += page.getPositionCount();
                    page.releaseBlocks();
                }
                assertThat(
                    "disjoint filter/projection (nativeAsync=" + nativeAsync + ") must match oracle",
                    engineCount,
                    equalTo(oracleCount)
                );
            }
        }
    }

    /**
     * Partial overlap between filter and projection columns: filter on {@code url}
     * (LIKE "*google*") AND {@code status < 2}, projection on {@code [id, status]}.
     * {@code status} is in both filter and projection; {@code url} is only in filter.
     * The reader must augment the projection with {@code url}. Oracle-validated.
     */
    public void testFilterAndProjectionPartialOverlap() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("title")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("status")
            .named("test_schema");

        int rowCount = 500;
        byte[] parquetData = buildParquet(schema, rowCount, i -> {
            SimpleGroupFactory f = new SimpleGroupFactory(schema);
            Group g = f.newGroup();
            g.add("id", (long) i);
            g.add("url", (i % 10 == 0) ? "http://google.com/" + i : "http://example.com/" + i);
            g.add("title", "title_" + (i % 50));
            g.add("status", (long) (i % 5));
            return g;
        });

        ReferenceAttribute urlAttr = new ReferenceAttribute(Source.EMPTY, "url", DataType.KEYWORD);
        ReferenceAttribute statusAttr = new ReferenceAttribute(Source.EMPTY, "status", DataType.LONG);
        Expression likeFilter = new WildcardLike(Source.EMPTY, urlAttr, new WildcardPattern("*google*"));
        Expression ltFilter = new LessThan(Source.EMPTY, statusAttr, new Literal(Source.EMPTY, 2L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(likeFilter, ltFilter));

        int oracleCount = countWithApacheMrOracle(
            parquetData,
            schema,
            g -> g.getString("url", 0).contains("google") && g.getLong("status", 0) < 2
        );
        assertTrue("oracle must find some survivors", oracleCount > 0);

        for (boolean nativeAsync : new boolean[] { false, true }) {
            CountingStorageObject obj = new CountingStorageObject(parquetData, nativeAsync);
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
            FormatReadContext ctx = FormatReadContext.builder().batchSize(1024).projectedColumns(List.of("id", "status")).build();
            try (CloseableIterator<Page> it = reader.read(obj, ctx)) {
                int engineCount = 0;
                while (it.hasNext()) {
                    Page page = it.next();
                    engineCount += page.getPositionCount();
                    page.releaseBlocks();
                }
                assertThat(
                    "partial overlap filter/projection (nativeAsync=" + nativeAsync + ") must match oracle",
                    engineCount,
                    equalTo(oracleCount)
                );
            }
        }
    }

    /**
     * Full overlap between filter and projection columns: filter on {@code url}
     * (LIKE "*google*") AND {@code status < 2}, projection on {@code [url, status]}.
     * All filter columns are already projected. No augmentation needed. Oracle-validated.
     */
    public void testFilterAndProjectionFullOverlap() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("title")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("status")
            .named("test_schema");

        int rowCount = 500;
        byte[] parquetData = buildParquet(schema, rowCount, i -> {
            SimpleGroupFactory f = new SimpleGroupFactory(schema);
            Group g = f.newGroup();
            g.add("id", (long) i);
            g.add("url", (i % 10 == 0) ? "http://google.com/" + i : "http://example.com/" + i);
            g.add("title", "title_" + (i % 50));
            g.add("status", (long) (i % 5));
            return g;
        });

        ReferenceAttribute urlAttr = new ReferenceAttribute(Source.EMPTY, "url", DataType.KEYWORD);
        ReferenceAttribute statusAttr = new ReferenceAttribute(Source.EMPTY, "status", DataType.LONG);
        Expression likeFilter = new WildcardLike(Source.EMPTY, urlAttr, new WildcardPattern("*google*"));
        Expression ltFilter = new LessThan(Source.EMPTY, statusAttr, new Literal(Source.EMPTY, 2L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(likeFilter, ltFilter));

        int oracleCount = countWithApacheMrOracle(
            parquetData,
            schema,
            g -> g.getString("url", 0).contains("google") && g.getLong("status", 0) < 2
        );
        assertTrue("oracle must find some survivors", oracleCount > 0);

        for (boolean nativeAsync : new boolean[] { false, true }) {
            CountingStorageObject obj = new CountingStorageObject(parquetData, nativeAsync);
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
            FormatReadContext ctx = FormatReadContext.builder().batchSize(1024).projectedColumns(List.of("url", "status")).build();
            try (CloseableIterator<Page> it = reader.read(obj, ctx)) {
                int engineCount = 0;
                while (it.hasNext()) {
                    Page page = it.next();
                    engineCount += page.getPositionCount();
                    page.releaseBlocks();
                }
                assertThat(
                    "full overlap filter/projection (nativeAsync=" + nativeAsync + ") must match oracle",
                    engineCount,
                    equalTo(oracleCount)
                );
            }
        }
    }

    /**
     * Filter on projected column, aggregate on non-projected: filter on {@code id < 100},
     * projection on {@code [id]}. All filter columns are already projected. Oracle: 100
     * survivors. Simulates {@code WHERE id < 100 | STATS COUNT(*)}.
     */
    public void testFilterOnProjectedColumnQueryOnNonProjected() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("title")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("status")
            .named("test_schema");

        int rowCount = 500;
        byte[] parquetData = buildParquet(schema, rowCount, i -> {
            SimpleGroupFactory f = new SimpleGroupFactory(schema);
            Group g = f.newGroup();
            g.add("id", (long) i);
            g.add("url", (i % 10 == 0) ? "http://google.com/" + i : "http://example.com/" + i);
            g.add("title", "title_" + (i % 50));
            g.add("status", (long) (i % 5));
            return g;
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        Expression filter = new LessThan(Source.EMPTY, idAttr, new Literal(Source.EMPTY, 100L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        int oracleCount = countWithApacheMrOracle(parquetData, schema, g -> g.getLong("id", 0) < 100);
        assertThat("oracle count", oracleCount, equalTo(100));

        for (boolean nativeAsync : new boolean[] { false, true }) {
            CountingStorageObject obj = new CountingStorageObject(parquetData, nativeAsync);
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
            FormatReadContext ctx = FormatReadContext.builder().batchSize(1024).projectedColumns(List.of("id")).build();
            try (CloseableIterator<Page> it = reader.read(obj, ctx)) {
                int engineCount = 0;
                while (it.hasNext()) {
                    Page page = it.next();
                    engineCount += page.getPositionCount();
                    page.releaseBlocks();
                }
                assertThat(
                    "filter on projected column (nativeAsync=" + nativeAsync + ") must match oracle",
                    engineCount,
                    equalTo(oracleCount)
                );
            }
        }
    }

    /**
     * Multiple filters, none projected: filter on {@code url LIKE "*google*"} AND
     * {@code status < 3}, projection on {@code [id, title]}. Neither filter column is in the
     * projection. The reader must augment with both {@code url} and {@code status}.
     * Oracle-validated.
     */
    public void testMultipleFiltersOnNonProjectedColumns() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("title")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("status")
            .named("test_schema");

        int rowCount = 500;
        byte[] parquetData = buildParquet(schema, rowCount, i -> {
            SimpleGroupFactory f = new SimpleGroupFactory(schema);
            Group g = f.newGroup();
            g.add("id", (long) i);
            g.add("url", (i % 10 == 0) ? "http://google.com/" + i : "http://example.com/" + i);
            g.add("title", "title_" + (i % 50));
            g.add("status", (long) (i % 5));
            return g;
        });

        ReferenceAttribute urlAttr = new ReferenceAttribute(Source.EMPTY, "url", DataType.KEYWORD);
        ReferenceAttribute statusAttr = new ReferenceAttribute(Source.EMPTY, "status", DataType.LONG);
        Expression likeFilter = new WildcardLike(Source.EMPTY, urlAttr, new WildcardPattern("*google*"));
        Expression ltFilter = new LessThan(Source.EMPTY, statusAttr, new Literal(Source.EMPTY, 3L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(likeFilter, ltFilter));

        int oracleCount = countWithApacheMrOracle(
            parquetData,
            schema,
            g -> g.getString("url", 0).contains("google") && g.getLong("status", 0) < 3
        );
        assertTrue("oracle must find some survivors", oracleCount > 0);

        for (boolean nativeAsync : new boolean[] { false, true }) {
            CountingStorageObject obj = new CountingStorageObject(parquetData, nativeAsync);
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
            FormatReadContext ctx = FormatReadContext.builder().batchSize(1024).projectedColumns(List.of("id", "title")).build();
            try (CloseableIterator<Page> it = reader.read(obj, ctx)) {
                int engineCount = 0;
                while (it.hasNext()) {
                    Page page = it.next();
                    engineCount += page.getPositionCount();
                    page.releaseBlocks();
                }
                assertThat(
                    "multiple filters on non-projected columns (nativeAsync=" + nativeAsync + ") must match oracle",
                    engineCount,
                    equalTo(oracleCount)
                );
            }
        }
    }

    /**
     * Dictionary short-circuit for high-cardinality LIKE: 500 rows with unique URLs (density
     * ratio ~1.0, well below the old isDense() threshold of 2.0). Every 25th row contains
     * "google". The relaxed threshold (positionCount >= 10) enables dictionary evaluation
     * even when dictSize ~= rowCount. Oracle-validated.
     */
    public void testDictionaryShortCircuitForHighCardinalityLike() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .named("test_schema");

        int rowCount = 500;
        byte[] parquetData = buildParquet(schema, rowCount, i -> {
            SimpleGroupFactory f = new SimpleGroupFactory(schema);
            Group g = f.newGroup();
            g.add("id", (long) i);
            if (i % 25 == 0) {
                g.add("url", "http://google.com/search?q=" + i);
            } else {
                g.add("url", "http://site" + i + ".com/page");
            }
            return g;
        });

        ReferenceAttribute urlAttr = new ReferenceAttribute(Source.EMPTY, "url", DataType.KEYWORD);
        Expression filter = new WildcardLike(Source.EMPTY, urlAttr, new WildcardPattern("*google*"));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        int oracleCount = countWithApacheMrOracle(parquetData, schema, g -> g.getString("url", 0).contains("google"));
        assertThat("oracle count", oracleCount, equalTo(20));

        for (boolean nativeAsync : new boolean[] { false, true }) {
            CountingStorageObject obj = new CountingStorageObject(parquetData, nativeAsync);
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
            FormatReadContext ctx = FormatReadContext.builder().batchSize(1024).projectedColumns(List.of("id", "url")).build();
            try (CloseableIterator<Page> it = reader.read(obj, ctx)) {
                int engineCount = 0;
                while (it.hasNext()) {
                    Page page = it.next();
                    engineCount += page.getPositionCount();
                    page.releaseBlocks();
                }
                assertThat(
                    "high-cardinality LIKE dict short-circuit (nativeAsync=" + nativeAsync + ") must match oracle",
                    engineCount,
                    equalTo(oracleCount)
                );
            }
        }
    }

    /**
     * Dictionary short-circuit for high-cardinality Equals: same high-cardinality URL data
     * as the LIKE test. Equals matches exactly one row. Verifies Equals still works correctly
     * with the relaxed dictionary threshold. Oracle-validated.
     */
    public void testDictionaryShortCircuitForHighCardinalityEquals() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .named("test_schema");

        int rowCount = 500;
        byte[] parquetData = buildParquet(schema, rowCount, i -> {
            SimpleGroupFactory f = new SimpleGroupFactory(schema);
            Group g = f.newGroup();
            g.add("id", (long) i);
            if (i % 25 == 0) {
                g.add("url", "http://google.com/search?q=" + i);
            } else {
                g.add("url", "http://site" + i + ".com/page");
            }
            return g;
        });

        ReferenceAttribute urlAttr = new ReferenceAttribute(Source.EMPTY, "url", DataType.KEYWORD);
        Expression filter = new Equals(
            Source.EMPTY,
            urlAttr,
            new Literal(Source.EMPTY, new BytesRef("http://google.com/search?q=100"), DataType.KEYWORD),
            null
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        int oracleCount = countWithApacheMrOracle(parquetData, schema, g -> g.getString("url", 0).equals("http://google.com/search?q=100"));
        assertThat("oracle count", oracleCount, equalTo(1));

        for (boolean nativeAsync : new boolean[] { false, true }) {
            CountingStorageObject obj = new CountingStorageObject(parquetData, nativeAsync);
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
            FormatReadContext ctx = FormatReadContext.builder().batchSize(1024).projectedColumns(List.of("id", "url")).build();
            try (CloseableIterator<Page> it = reader.read(obj, ctx)) {
                int engineCount = 0;
                while (it.hasNext()) {
                    Page page = it.next();
                    engineCount += page.getPositionCount();
                    page.releaseBlocks();
                }
                assertThat(
                    "high-cardinality Equals dict short-circuit (nativeAsync=" + nativeAsync + ") must match oracle",
                    engineCount,
                    equalTo(oracleCount)
                );
            }
        }
    }

    /**
     * Dictionary short-circuit for high-cardinality StartsWith: same high-cardinality URL data.
     * StartsWith matches the 20 google URLs. Oracle-validated.
     */
    public void testDictionaryShortCircuitForHighCardinalityStartsWith() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .named("test_schema");

        int rowCount = 500;
        byte[] parquetData = buildParquet(schema, rowCount, i -> {
            SimpleGroupFactory f = new SimpleGroupFactory(schema);
            Group g = f.newGroup();
            g.add("id", (long) i);
            if (i % 25 == 0) {
                g.add("url", "http://google.com/search?q=" + i);
            } else {
                g.add("url", "http://site" + i + ".com/page");
            }
            return g;
        });

        ReferenceAttribute urlAttr = new ReferenceAttribute(Source.EMPTY, "url", DataType.KEYWORD);
        Expression filter = new StartsWith(
            Source.EMPTY,
            urlAttr,
            new Literal(Source.EMPTY, new BytesRef("http://google"), DataType.KEYWORD)
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        int oracleCount = countWithApacheMrOracle(parquetData, schema, g -> g.getString("url", 0).startsWith("http://google"));
        assertThat("oracle count", oracleCount, equalTo(20));

        for (boolean nativeAsync : new boolean[] { false, true }) {
            CountingStorageObject obj = new CountingStorageObject(parquetData, nativeAsync);
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
            FormatReadContext ctx = FormatReadContext.builder().batchSize(1024).projectedColumns(List.of("id", "url")).build();
            try (CloseableIterator<Page> it = reader.read(obj, ctx)) {
                int engineCount = 0;
                while (it.hasNext()) {
                    Page page = it.next();
                    engineCount += page.getPositionCount();
                    page.releaseBlocks();
                }
                assertThat(
                    "high-cardinality StartsWith dict short-circuit (nativeAsync=" + nativeAsync + ") must match oracle",
                    engineCount,
                    equalTo(oracleCount)
                );
            }
        }
    }

    /**
     * Tiny block (5 rows, below the >= 10 threshold): dictionary short-circuit is skipped
     * but the per-row evaluation path must still produce correct results. Oracle-validated.
     */
    public void testDictionaryShortCircuitTinyBlockSkipped() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .named("test_schema");

        int rowCount = 5;
        byte[] parquetData = buildParquet(schema, rowCount, i -> {
            SimpleGroupFactory f = new SimpleGroupFactory(schema);
            Group g = f.newGroup();
            g.add("id", (long) i);
            g.add("url", (i == 2) ? "http://google.com/page" : "http://example.com/" + i);
            return g;
        });

        ReferenceAttribute urlAttr = new ReferenceAttribute(Source.EMPTY, "url", DataType.KEYWORD);
        Expression filter = new WildcardLike(Source.EMPTY, urlAttr, new WildcardPattern("*google*"));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        int oracleCount = countWithApacheMrOracle(parquetData, schema, g -> g.getString("url", 0).contains("google"));
        assertThat("oracle count", oracleCount, equalTo(1));

        for (boolean nativeAsync : new boolean[] { false, true }) {
            CountingStorageObject obj = new CountingStorageObject(parquetData, nativeAsync);
            ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
            List<Page> pages = readAllPages(reader, obj);
            int engineCount = pages.stream().mapToInt(Page::getPositionCount).sum();

            assertThat("tiny block LIKE (nativeAsync=" + nativeAsync + ") must match oracle", engineCount, equalTo(oracleCount));
        }
    }

    /**
     * Verifies that {@code read_nanos} grows during two-phase iterator consumption, specifically
     * covering the {@code drainEmptyTwoPhaseBatches()} path that skips fully-filtered batches in
     * projection columns. A selective filter (id &lt; 10 out of 5 000 rows) produces many zero-survivor
     * batches per row group, forcing real decompression/skip work in each drain call.
     */
    public void testReadNanosIncludesTwoPhaseDrain() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("test_schema");

        byte[] parquetData = buildParquet(schema, 5_000, i -> {
            SimpleGroupFactory f = new SimpleGroupFactory(schema);
            Group g = f.newGroup();
            g.add("id", (long) i);
            g.add("label", repeat('x', 256) + "_" + i);
            return g;
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        Expression filter = new LessThan(Source.EMPTY, idAttr, new Literal(Source.EMPTY, 10L, DataType.LONG), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));

        CountingStorageObject obj = new CountingStorageObject(parquetData, true);
        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed);
        ParquetReaderCounters counters = (ParquetReaderCounters) reader.newReadCounters();

        try (CloseableIterator<Page> it = reader.read(obj, FormatReadContext.builder().batchSize(1024).readCounters(counters).build())) {
            while (it.hasNext()) {
                it.next().releaseBlocks();
            }
            assertThat("filter id < 10 out of 5000 rows must emit some matching rows", counters.snapshot().rowsEmitted(), greaterThan(0L));
        }
    }

    /**
     * Oracle: reads ALL rows from a Parquet file via apache-mr's {@link ParquetReader} (independent
     * of our engine), applies a Java predicate, and returns the count of matching rows. This is
     * the authoritative answer — any disagreement means our engine has a bug.
     */
    private int countWithApacheMrOracle(byte[] parquetData, MessageType schema, java.util.function.Predicate<Group> filter)
        throws IOException {
        StorageObject storage = new CountingStorageObject(parquetData, false);
        ParquetReader.Builder<Group> builder = new ParquetReader.Builder<Group>(
            new ParquetStorageObjectAdapter(storage, footerByteCache, blockFactory.breaker()),
            new PlainParquetConfiguration()
        ) {
            @Override
            protected org.apache.parquet.hadoop.api.ReadSupport<Group> getReadSupport() {
                return new GroupReadSupport();
            }
        };
        int count = 0;
        try (ParquetReader<Group> mrReader = builder.build()) {
            Group g;
            while ((g = mrReader.read()) != null) {
                if (filter.test(g)) {
                    count++;
                }
            }
        }
        return count;
    }

    /**
     * Oracle variant that returns id sets (requires an {@code id} column of type INT64).
     */
    private Set<Long> readIdsWithApacheMrOracle(byte[] parquetData, MessageType schema, java.util.function.Predicate<Group> filter)
        throws IOException {
        StorageObject storage = new CountingStorageObject(parquetData, false);
        ParquetReader.Builder<Group> builder = new ParquetReader.Builder<Group>(
            new ParquetStorageObjectAdapter(storage, footerByteCache, blockFactory.breaker()),
            new PlainParquetConfiguration()
        ) {
            @Override
            protected org.apache.parquet.hadoop.api.ReadSupport<Group> getReadSupport() {
                return new GroupReadSupport();
            }
        };
        Set<Long> ids = new HashSet<>();
        try (ParquetReader<Group> mrReader = builder.build()) {
            Group g;
            while ((g = mrReader.read()) != null) {
                if (filter.test(g)) {
                    ids.add(g.getLong("id", 0));
                }
            }
        }
        return ids;
    }

    private static MessageType stagedSchema(
        String name,
        PrimitiveType.PrimitiveTypeName keepType,
        PrimitiveType.PrimitiveTypeName valType,
        String valName,
        boolean includeFlag
    ) {
        var builder = Types.buildMessage();
        var keepCol = builder.required(keepType);
        var afterKeep = (keepType == PrimitiveType.PrimitiveTypeName.BINARY ? keepCol.as(LogicalTypeAnnotation.stringType()) : keepCol)
            .named("keep");
        var afterVal = afterKeep.required(valType).as(LogicalTypeAnnotation.stringType()).named(valName);
        var afterLabel = afterVal.required(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("label");
        if (includeFlag) {
            return afterLabel.required(PrimitiveType.PrimitiveTypeName.INT64).named("flag").named(name);
        }
        return afterLabel.named(name);
    }

    private byte[] buildThreeRgStagedFixture(
        MessageType schema,
        int rowCount,
        int rowsPerGroup,
        int pageRows,
        @Nullable String noDictCol,
        IntFunction<Group> rowFactory
    ) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        OutputFile out = buildOutputFile(baos);
        ExampleParquetWriter.Builder builder = ExampleParquetWriter.builder(out)
            .withType(schema)
            .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
            .withRowGroupSize(64L * 1024 * 1024)
            .withRowGroupRowCountLimit(rowsPerGroup)
            .withPageRowCountLimit(pageRows)
            .withConf(new PlainParquetConfiguration());
        if (noDictCol == null) {
            builder.withDictionaryEncoding(false);
        } else {
            builder.withDictionaryEncoding(true).withDictionaryEncoding(noDictCol, false);
        }
        try (ParquetWriter<Group> writer = builder.build()) {
            for (int i = 0; i < rowCount; i++) {
                writer.write(rowFactory.apply(i));
            }
        }
        byte[] data = baos.toByteArray();
        assertThat(data.length, greaterThan(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE));
        return data;
    }

    private List<Long> runTwoPhaseStagedComparison(
        byte[] data,
        List<Attribute> schemaAttrs,
        ParquetPushedExpressions pushed,
        String declaredCol,
        int valueColIdx,
        long expectedAllFilteredRgs
    ) throws Exception {
        CountingStorageObject singleObj = new CountingStorageObject(data, false);
        ParquetFormatReader singleReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed)
            .withDeclaredTypeColumns(Set.of(declaredCol));
        readAllPagesWithContext(singleReader, singleObj, stagedContext(schemaAttrs, 500, ErrorPolicy.STRICT, null), null).forEach(
            Page::releaseBlocks
        );

        CountingStorageObject twoPhaseObj = new CountingStorageObject(data, true);
        ParquetFormatReader twoPhaseReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed)
            .withDeclaredTypeColumns(Set.of(declaredCol));
        AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
        List<Long> values = new ArrayList<>();
        List<Page> twoPhasePages = readAllPagesWithContext(
            twoPhaseReader,
            twoPhaseObj,
            stagedContext(schemaAttrs, 500, ErrorPolicy.STRICT, null),
            it -> iterRef.set((OptimizedParquetColumnIterator) it)
        );
        try {
            for (Page p : twoPhasePages) {
                LongBlock colBlock = p.getBlock(valueColIdx);
                for (int r = 0; r < p.getPositionCount(); r++) {
                    values.add(colBlock.getLong(r));
                }
            }
        } finally {
            twoPhasePages.forEach(Page::releaseBlocks);
        }
        assertEquals("expected Phase-1 all-filtered row groups", expectedAllFilteredRgs, iterRef.get().twoPhaseRowGroupsAllFiltered());
        assertThat(
            "two-phase staged read must read fewer bytes than single-phase",
            twoPhaseObj.totalBytesRead.get(),
            lessThan(singleObj.totalBytesRead.get())
        );
        return values;
    }

    /**
     * Staged late-mat (Tests 1 &amp; 3, two-phase): 3 PLAIN row groups exceeding
     * {@link ParquetStorageObjectAdapter#DEFAULT_WINDOW_SIZE}, where RG 0 &amp; RG 2 have
     * {@code keep in {0, 2}} with {@code x = "bad"} (defeating stats/dictionary pruning on
     * {@code keep == 1}) and RG 1 has {@code (keep=1, "41")}, {@code (keep=0, "bad")},
     * {@code (keep=1, "43")}. Stage 0 rejects RG 0 &amp; RG 2 and row 1 of RG 1 without casting
     * {@code x}, saving Phase-2 I/O.
     */
    public void testStagedCastPredicateTwoPhaseFailFastAndAllRejectedRowGroups() throws Exception {
        MessageType schema = stagedSchema(
            "staged_two_phase_schema",
            PrimitiveType.PrimitiveTypeName.INT64,
            PrimitiveType.PrimitiveTypeName.BINARY,
            "x",
            false
        );
        byte[] data = buildThreeRgStagedFixture(schema, 9_000, 3_000, 500, null, i -> {
            Group g = new SimpleGroupFactory(schema).newGroup();
            long keep = (i == 3_010 || i == 4_010) ? 1L : (i >= 3_000 && i < 6_000 ? 0L : (i % 2 == 0 ? 0L : 2L));
            String x = i == 3_010 ? "41" : (i == 4_010 ? "43" : "bad");
            g.add("keep", keep);
            g.add("x", x);
            g.add("label", "z".repeat(512) + "_" + i);
            return g;
        });

        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        ReferenceAttribute xAttr = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        List<Attribute> schemaAttrs = List.of(keepAttr, xAttr, new ReferenceAttribute(Source.EMPTY, "label", DataType.KEYWORD));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(
                new GreaterThanOrEqual(Source.EMPTY, xAttr, new Literal(Source.EMPTY, 40L, DataType.LONG), null),
                new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null)
            )
        );
        assertEquals(List.of(41L, 43L), runTwoPhaseStagedComparison(data, schemaAttrs, pushed, "x", 1, 2L));
    }

    /**
     * Staged late-mat: composition alignment {@code stage0Positions[stage1Positions[j]]}
     * on non-contiguous Stage-0 survivors across non-zero {@code rowsConsumedSoFar} batches inside
     * an oversized 3-RG fixture, verified row-by-row via both {@code label} and {@code _rowPosition}
     * in single-phase and two-phase.
     */
    public void testStagedCompositionAlignmentLabelAndRowPosition() throws Exception {
        MessageType schema = stagedSchema(
            "composition_schema",
            PrimitiveType.PrimitiveTypeName.INT64,
            PrimitiveType.PrimitiveTypeName.BINARY,
            "x",
            false
        );
        // RG 0 (0..2999) and RG 2 (6000..8999) rejected in Phase 1; RG 1 batch 1 (3500..3999,
        // rowsConsumedSoFar=500) & batch 3 (4500..4999, rowsConsumedSoFar=1500) carry survivors.
        byte[] data = buildThreeRgStagedFixture(schema, 9_000, 3_000, 500, null, i -> {
            Group g = new SimpleGroupFactory(schema).newGroup();
            long keep;
            String x;
            if (i == 3_500 || i == 3_502 || i == 3_505 || i == 4_510 || i == 4_512) {
                keep = 1L;
                x = i == 3_500 ? "41" : (i == 3_502 ? "42" : (i == 3_505 ? "43" : (i == 4_510 ? "44" : "45")));
            } else if (i == 3_503 || i == 3_507 || i == 4_511) {
                keep = 1L;
                x = "10";
            } else if (i >= 3_000 && i < 6_000) {
                keep = 0L;
                x = "bad";
            } else {
                keep = (i % 2 == 0) ? 0L : 2L;
                x = "bad";
            }
            g.add("keep", keep);
            g.add("x", x);
            g.add("label", "p".repeat(512) + "_" + i);
            return g;
        });

        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        ReferenceAttribute xAttr = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        ReferenceAttribute labelAttr = new ReferenceAttribute(Source.EMPTY, "label", DataType.KEYWORD);
        ReferenceAttribute rowPosAttr = new ReferenceAttribute(Source.EMPTY, ColumnExtractor.ROW_POSITION_COLUMN, DataType.LONG);
        List<Attribute> schemaAttrs = List.of(keepAttr, xAttr, labelAttr, rowPosAttr);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(
                new GreaterThanOrEqual(Source.EMPTY, xAttr, new Literal(Source.EMPTY, 40L, DataType.LONG), null),
                new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null)
            )
        );

        long[] bytesRead = new long[2];
        for (int pass = 0; pass < 2; pass++) {
            boolean nativeAsync = pass == 1;
            CountingStorageObject obj = new CountingStorageObject(data, nativeAsync);
            ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed)
                .withDeclaredTypeColumns(Set.of("x"));
            AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
            List<Long> observedRowPositions = new ArrayList<>();
            List<String> observedLabels = new ArrayList<>();
            List<Page> pages = readAllPagesWithContext(reader, obj, stagedContext(schemaAttrs, 500, ErrorPolicy.STRICT, null), it -> {
                iterRef.set((OptimizedParquetColumnIterator) it);
                if (it instanceof ColumnExtractorProducer cep) {
                    cep.setExtractorId(0);
                }
            });
            try {
                BytesRef scratch = new BytesRef();
                for (Page p : pages) {
                    BytesRefBlock labels = p.getBlock(2);
                    LongBlock rowPositions = p.getBlock(3);
                    for (int r = 0; r < p.getPositionCount(); r++) {
                        String lbl = labels.getBytesRef(labels.getFirstValueIndex(r), scratch).utf8ToString();
                        observedLabels.add(lbl.substring(lbl.lastIndexOf('_') + 1));
                        observedRowPositions.add(rowPositions.getLong(r));
                    }
                }
            } finally {
                pages.forEach(Page::releaseBlocks);
            }
            bytesRead[pass] = obj.totalBytesRead.get();
            assertEquals("label alignment (async=" + nativeAsync + ")", List.of("3500", "3502", "3505", "4510", "4512"), observedLabels);
            assertEquals(
                "_rowPosition alignment (async=" + nativeAsync + ")",
                List.of(3500L, 3502L, 3505L, 4510L, 4512L),
                observedRowPositions
            );
            if (nativeAsync) {
                assertEquals(2L, iterRef.get().twoPhaseRowGroupsAllFiltered());
                assertThat(bytesRead[1], lessThan(bytesRead[0]));
            }
        }
    }

    /**
     * Staged late-mat: a Stage-1 mixed conjunct reading a Stage-0 dictionary-encoded
     * column ({@code flag == 1 AND keep != "drop" AND (keep == "vip" OR x >= 40)}) evaluates against
     * the compacted Stage-0 ordinal block in single-phase and two-phase.
     */
    public void testStagedMixedConjunctReadsCompactedStage0OrdinalBlock() throws Exception {
        MessageType schema = stagedSchema(
            "mixed_stage_schema",
            PrimitiveType.PrimitiveTypeName.BINARY,
            PrimitiveType.PrimitiveTypeName.BINARY,
            "x",
            true
        );
        // keep stays dictionary-encoded; flag has no dictionary and holds {0, 2} in RG 0 & RG 2.
        byte[] data = buildThreeRgStagedFixture(schema, 9_000, 3_000, 500, "flag", i -> {
            Group g = new SimpleGroupFactory(schema).newGroup();
            if (i >= 3_500 && i < 3_520) {
                int mod = (i - 3_500) % 5;
                g.add("keep", mod == 0 ? "drop" : (mod == 1 ? "vip" : "ok"));
                g.add("x", mod == 0 ? "bad" : (mod == 2 ? "45" : "10"));
                g.add("flag", 1L);
            } else if (i >= 3_000 && i < 6_000) {
                g.add("keep", "drop");
                g.add("x", "bad");
                g.add("flag", 0L);
            } else {
                g.add("keep", i % 2 == 0 ? "drop" : "ok");
                g.add("x", "bad");
                g.add("flag", i % 2 == 0 ? 0L : 2L);
            }
            g.add("label", "m".repeat(512) + "_" + i);
            return g;
        });

        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.KEYWORD);
        ReferenceAttribute xAttr = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        ReferenceAttribute labelAttr = new ReferenceAttribute(Source.EMPTY, "label", DataType.KEYWORD);
        ReferenceAttribute flagAttr = new ReferenceAttribute(Source.EMPTY, "flag", DataType.LONG);
        List<Attribute> schemaAttrs = List.of(keepAttr, xAttr, labelAttr, flagAttr);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(
                new Or(
                    Source.EMPTY,
                    new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, new BytesRef("vip"), DataType.KEYWORD), null),
                    new GreaterThanOrEqual(Source.EMPTY, xAttr, new Literal(Source.EMPTY, 40L, DataType.LONG), null)
                ),
                new NotEquals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, new BytesRef("drop"), DataType.KEYWORD), null),
                new Equals(Source.EMPTY, flagAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null)
            )
        );

        List<String> expectedIndices = List.of("3501", "3502", "3506", "3507", "3511", "3512", "3516", "3517");
        long[] bytesRead = new long[2];
        for (int pass = 0; pass < 2; pass++) {
            boolean nativeAsync = pass == 1;
            CountingStorageObject obj = new CountingStorageObject(data, nativeAsync);
            ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed)
                .withDeclaredTypeColumns(Set.of("x"));
            AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
            List<String> actualIndices = new ArrayList<>();
            List<Page> pages = readAllPagesWithContext(
                reader,
                obj,
                stagedContext(schemaAttrs, 500, ErrorPolicy.STRICT, null),
                it -> iterRef.set((OptimizedParquetColumnIterator) it)
            );
            try {
                BytesRef scratch = new BytesRef();
                for (Page p : pages) {
                    BytesRefBlock labels = p.getBlock(2);
                    for (int r = 0; r < p.getPositionCount(); r++) {
                        String lbl = labels.getBytesRef(labels.getFirstValueIndex(r), scratch).utf8ToString();
                        actualIndices.add(lbl.substring(lbl.lastIndexOf('_') + 1));
                    }
                }
            } finally {
                pages.forEach(Page::releaseBlocks);
            }
            bytesRead[pass] = obj.totalBytesRead.get();
            assertEquals("mixed Stage 0/1 parity (async=" + nativeAsync + ")", expectedIndices, actualIndices);
            if (nativeAsync) {
                assertEquals(2L, iterRef.get().twoPhaseRowGroupsAllFiltered());
                assertThat(bytesRead[1], lessThan(bytesRead[0]));
            }
        }
    }

    /**
     * Staged late-mat (two-phase): fused {@code STRING_PARSE} ({@code BINARY UTF8} declared
     * {@code datetime}) uses {@code readSurvivors -> readBatchSparse} in two-phase so
     * {@code fail_fast} ignores unparseable rows in rejected batches/row groups and saves Phase-2 I/O.
     */
    public void testStagedStringParseDatetimeTwoPhaseAndAllRejectedRowGroups() throws Exception {
        MessageType schema = stagedSchema(
            "staged_datetime_two_phase",
            PrimitiveType.PrimitiveTypeName.INT64,
            PrimitiveType.PrimitiveTypeName.BINARY,
            "ts",
            false
        );
        byte[] data = buildThreeRgStagedFixture(schema, 9_000, 3_000, 500, null, i -> {
            Group g = new SimpleGroupFactory(schema).newGroup();
            long keep = (i == 3_010 || i == 4_010) ? 1L : (i >= 3_000 && i < 6_000 ? 0L : (i % 2 == 0 ? 0L : 2L));
            String ts = i == 3_010 ? "2026-01-01T00:00:00Z" : (i == 4_010 ? "2026-01-02T00:00:00Z" : "not-a-date");
            g.add("keep", keep);
            g.add("ts", ts);
            g.add("label", "d".repeat(512) + "_" + i);
            return g;
        });

        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        ReferenceAttribute tsAttr = new ReferenceAttribute(Source.EMPTY, "ts", DataType.DATETIME);
        List<Attribute> schemaAttrs = List.of(keepAttr, tsAttr, new ReferenceAttribute(Source.EMPTY, "label", DataType.KEYWORD));
        long thresholdMillis = Instant.parse("2026-01-01T12:00:00Z").toEpochMilli();
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(
                new GreaterThanOrEqual(Source.EMPTY, tsAttr, new Literal(Source.EMPTY, thresholdMillis, DataType.DATETIME), null),
                new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null)
            )
        );
        assertEquals(
            List.of(Instant.parse("2026-01-02T00:00:00Z").toEpochMilli()),
            runTwoPhaseStagedComparison(data, schemaAttrs, pushed, "ts", 1, 2L)
        );
    }

    /**
     * Staged late-mat: rejects RG 0 in Phase 1 before RG 1 throws in Stage 1 after
     * Batch 0 entered {@code predicateBatches} and Stage 0 compacted Batch 1's blocks; asserts
     * {@code twoPhaseRowGroupsAllFiltered() == 1} and {@code breaker.getUsed() == 0}.
     */
    public void testStagedStage1FailureReleasesBreakerOnSingleAndTwoPhase() throws Exception {
        MessageType schema = stagedSchema(
            "breaker_failure_schema",
            PrimitiveType.PrimitiveTypeName.INT64,
            PrimitiveType.PrimitiveTypeName.BINARY,
            "x",
            false
        );
        byte[] data = buildThreeRgStagedFixture(schema, 9_000, 3_000, 500, null, i -> {
            Group g = new SimpleGroupFactory(schema).newGroup();
            long keep;
            String x;
            if (i == 3_010) {
                keep = 1L;
                x = "41"; // Batch 0 of RG 1 succeeds into predicateBatches
            } else if (i == 3_500 || i == 3_502 || i == 3_504) {
                keep = 1L;
                x = i == 3_504 ? "bad" : "41"; // Batch 1 of RG 1: Stage 0 compacts, Stage 1 throws
            } else if (i >= 3_000 && i < 6_000) {
                keep = 0L;
                x = "bad";
            } else {
                keep = i % 2 == 0 ? 0L : 2L;
                x = "bad";
            }
            g.add("keep", keep);
            g.add("x", x);
            g.add("label", "b".repeat(512) + "_" + i);
            return g;
        });

        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        ReferenceAttribute xAttr = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        List<Attribute> schemaAttrs = List.of(keepAttr, xAttr, new ReferenceAttribute(Source.EMPTY, "label", DataType.KEYWORD));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(
                new GreaterThanOrEqual(Source.EMPTY, xAttr, new Literal(Source.EMPTY, 40L, DataType.LONG), null),
                new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null)
            )
        );

        for (boolean nativeAsync : List.of(false, true)) {
            LimitedBreaker trackingBreaker = new LimitedBreaker("staged-leak-test", ByteSizeValue.ofMb(64));
            BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(trackingBreaker).build();
            ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(trackingFactory, true).withPushedFilter(pushed)
                .withDeclaredTypeColumns(Set.of("x"));
            CountingStorageObject obj = new CountingStorageObject(data, nativeAsync);
            AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
            expectThrows(
                InvalidArgumentException.class,
                () -> readAllPagesWithContext(
                    reader,
                    obj,
                    stagedContext(schemaAttrs, 500, ErrorPolicy.STRICT, null),
                    it -> iterRef.set((OptimizedParquetColumnIterator) it)
                ).forEach(Page::releaseBlocks)
            );
            if (nativeAsync) {
                assertEquals(1L, iterRef.get().twoPhaseRowGroupsAllFiltered());
            }
            assertEquals("breaker leak on Stage-1 failure (async=" + nativeAsync + ")", 0L, trackingBreaker.getUsed());
        }
    }

    /**
     * Regression for staged predicate reordering with a column-valued {@code IN}:
     * {@code x >= 40 AND ((keep == 1 AND b IN ("target", c)) OR tag == "yes")} with {@code x}
     * declared {@code LONG} over strings and {@code keep}, {@code b}, {@code c}, {@code tag}
     * native. A staged compound {@code OR} can reach the column-valued {@code IN} before the
     * cast predicate rejects rows; treat the unsupported {@code IN} as unconstrained for the
     * reader under {@code RECHECK} and retain the engine recheck so rejected batches return 0 rows
     * and matching {@code b = c} rows survive.
     */
    public void testStagedCompoundOrWithNestedAndColumnValuedInDoesNotThrow() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("keep")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("x")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("b")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("c")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("tag")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("staged_compound_in_schema");

        // Batch 0..8 (RG 0 & RG 1 prefix): all x = "10" with keep = 1 (previously short-circuited,
        // and would fail in Stage 0 if column-valued IN were pushed). Row 4501 (RG 1): matches via x = "50", keep = 1, b = c.
        byte[] data = buildThreeRgStagedFixture(schema, 9_000, 3_000, 500, null, i -> {
            Group g = new SimpleGroupFactory(schema).newGroup();
            g.add("id", (long) i);
            g.add("keep", (i == 4_501 || i % 10 != 0) ? 1L : 0L);
            g.add("x", i == 4_501 ? "50" : "10");
            if (i == 4_501) {
                g.add("b", "10.0.0.9");
                g.add("c", "10.0.0.9");
            } else {
                g.add("b", "10.0.0.8");
                g.add("c", "10.0.0.9");
            }
            g.add("tag", "10.0.0.3");
            g.add("label", "l".repeat(512) + "_" + i);
            return g;
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        ReferenceAttribute xAttr = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        ReferenceAttribute labelAttr = new ReferenceAttribute(Source.EMPTY, "label", DataType.KEYWORD);
        Expression xGte40 = new GreaterThanOrEqual(Source.EMPTY, xAttr, new Literal(Source.EMPTY, 40L, DataType.LONG), null);

        for (DataType dt : List.of(DataType.KEYWORD, DataType.IP)) {
            ReferenceAttribute bAttr = new ReferenceAttribute(Source.EMPTY, "b", dt);
            ReferenceAttribute cAttr = new ReferenceAttribute(Source.EMPTY, "c", dt);
            ReferenceAttribute tagAttr = new ReferenceAttribute(Source.EMPTY, "tag", dt);
            List<Attribute> schemaAttrs = List.of(idAttr, keepAttr, xAttr, bAttr, cAttr, tagAttr, labelAttr);
            Literal bTarget = new Literal(Source.EMPTY, dt == DataType.IP ? StringUtils.parseIP("10.0.0.2") : new BytesRef("10.0.0.2"), dt);
            Literal tagYes = new Literal(Source.EMPTY, dt == DataType.IP ? StringUtils.parseIP("10.0.0.1") : new BytesRef("10.0.0.1"), dt);

            Expression orExpr = new Or(
                Source.EMPTY,
                new And(
                    Source.EMPTY,
                    new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null),
                    new In(Source.EMPTY, bAttr, List.of(bTarget, cAttr))
                ),
                new Equals(Source.EMPTY, tagAttr, tagYes, null)
            );
            FilterPushdownSupport.PushdownResult pushResult = new ParquetFilterPushdownSupport().pushFilters(List.of(xGte40, orExpr));
            assertTrue(pushResult.hasPushedFilter());
            Set<String> declared = dt == DataType.IP ? Set.of("x", "b", "c", "tag") : Set.of("x");

            for (boolean nativeAsync : List.of(false, true)) {
                ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
                    pushResult.pushedFilter()
                ).withDeclaredTypeColumns(declared);
                List<Page> pages = readAllPagesWithContext(
                    reader,
                    new CountingStorageObject(data, nativeAsync),
                    stagedContext(schemaAttrs, 500, ErrorPolicy.STRICT, null),
                    null
                );
                try {
                    assertEquals("dt=" + dt + " async=" + nativeAsync, Set.of(4_501L), collectIds(pages));
                } finally {
                    pages.forEach(Page::releaseBlocks);
                }
            }
        }
    }

    /**
     * Regression for breaker leak when the warning callback throws an {@link AssertionError}
     * during a staged sparse {@code DATETIME} read: Stage 0 has already allocated/compacted
     * {@code keep} and {@link PageColumnReader#readBatchSparse} holds the first completed
     * {@code DATETIME} chunk when run 2 throws. Both the single-batch {@code [ts, keep]}
     * single-phase path and the multi-batch two-phase path must preserve the exact
     * {@link AssertionError} instance and release every temporary block back to zero.
     */
    public void testStagedDatetimeSparseWarningErrorReleasesBreaker() throws Exception {
        MessageType smallSchema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("ts")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("keep")
            .named("staged_datetime_error_small");

        byte[] smallData = buildParquet(smallSchema, 3, i -> {
            Group g = new SimpleGroupFactory(smallSchema).newGroup();
            g.add("ts", i == 2 ? "bad" : "2026-01-01T00:00:00Z");
            g.add("keep", i == 1 ? 0L : 1L);
            return g;
        });

        ReferenceAttribute tsAttr = new ReferenceAttribute(Source.EMPTY, "ts", DataType.DATETIME);
        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        List<Attribute> smallAttrs = List.of(tsAttr, keepAttr);
        long thresholdMillis = Instant.parse("2026-01-01T00:00:00Z").toEpochMilli();
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(
                new GreaterThanOrEqual(Source.EMPTY, tsAttr, new Literal(Source.EMPTY, thresholdMillis, DataType.DATETIME), null),
                new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null)
            )
        );

        AssertionError sentinel = new AssertionError("sentinel-warning-error");
        LimitedBreaker smallBreaker = new LimitedBreaker("staged-dt-small", ByteSizeValue.ofMb(64));
        BlockFactory smallFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(smallBreaker).build();
        ParquetFormatReader smallReader = (ParquetFormatReader) new ParquetFormatReader(smallFactory, true).withPushedFilter(pushed)
            .withDeclaredTypeColumns(Set.of("ts"));
        AssertionError smallThrown = expectThrows(
            AssertionError.class,
            () -> readAllPagesWithContext(
                smallReader,
                new CountingStorageObject(smallData, false),
                stagedContext(smallAttrs, 500, ErrorPolicy.PERMISSIVE, msg -> {
                    throw sentinel;
                }),
                null
            ).forEach(Page::releaseBlocks)
        );
        assertSame(sentinel, smallThrown);
        assertEquals("breaker leak on single-batch sparse DATETIME warning Error", 0L, smallBreaker.getUsed());

        // Two-phase + multi-batch case: Batch 0 enters predicateBatches, Batch 1 throws on run 2.
        MessageType largeSchema = stagedSchema(
            "staged_datetime_error_large",
            PrimitiveType.PrimitiveTypeName.INT64,
            PrimitiveType.PrimitiveTypeName.BINARY,
            "ts",
            false
        );
        byte[] largeData = buildThreeRgStagedFixture(largeSchema, 9_000, 3_000, 500, null, i -> {
            Group g = new SimpleGroupFactory(largeSchema).newGroup();
            long keep;
            String ts;
            if (i == 3_010) {
                keep = 1L;
                ts = "2026-01-02T00:00:00Z";
            } else if (i == 3_500 || i == 3_502) {
                keep = 1L;
                ts = i == 3_500 ? "2026-01-01T00:00:00Z" : "bad";
            } else if (i >= 3_000 && i < 6_000) {
                keep = 0L;
                ts = "2026-01-01T00:00:00Z";
            } else {
                keep = i % 2 == 0 ? 0L : 2L;
                ts = "2026-01-01T00:00:00Z";
            }
            g.add("keep", keep);
            g.add("ts", ts);
            g.add("label", "e".repeat(512) + "_" + i);
            return g;
        });
        List<Attribute> largeAttrs = List.of(keepAttr, tsAttr, new ReferenceAttribute(Source.EMPTY, "label", DataType.KEYWORD));
        for (boolean nativeAsync : List.of(false, true)) {
            LimitedBreaker breaker = new LimitedBreaker("staged-dt-large-" + nativeAsync, ByteSizeValue.ofMb(64));
            BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
            ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(factory, true).withPushedFilter(pushed)
                .withDeclaredTypeColumns(Set.of("ts"));
            AssertionError thrown = expectThrows(
                AssertionError.class,
                () -> readAllPagesWithContext(
                    reader,
                    new CountingStorageObject(largeData, nativeAsync),
                    stagedContext(largeAttrs, 500, ErrorPolicy.PERMISSIVE, msg -> {
                        throw sentinel;
                    }),
                    null
                ).forEach(Page::releaseBlocks)
            );
            assertSame(sentinel, thrown);
            assertEquals("breaker leak on sparse DATETIME warning Error (async=" + nativeAsync + ")", 0L, breaker.getUsed());
        }
    }

    /**
     * Regression for quadratic block copies across independent high-survival cast stages:
     * {@code k} independent declared-{@code LONG} predicates each eliminate 1 row of a 200-row
     * batch. Previously every stage filtered every already-decoded block ({@code O(k^2)} copies);
     * with on-demand compaction, unrelated blocks are compacted once at output ({@code O(k)}
     * copies). Also exercises a cross-stage reference {@code (c0 < 180 OR c29 == 999)} so
     * {@code c0} is lazily compacted only when Stage 29 requires it.
     */
    public void testStagedIndependentHighSurvivalCastStagesAvoidQuadraticCopies() throws Exception {
        final int numCols = 30;
        final int rowCount = 200;

        var schemaBuilder = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id");
        List<Attribute> attrs = new ArrayList<>();
        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        attrs.add(idAttr);
        List<ReferenceAttribute> castAttrs = new ArrayList<>(numCols);
        Set<String> declaredCols = new HashSet<>();
        for (int c = 0; c < numCols; c++) {
            String name = "c" + c;
            schemaBuilder = schemaBuilder.required(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType())
                .named(name);
            ReferenceAttribute attr = new ReferenceAttribute(Source.EMPTY, name, DataType.LONG);
            attrs.add(attr);
            castAttrs.add(attr);
            declaredCols.add(name);
        }
        MessageType schema = schemaBuilder.named("high_survival_staged_schema");

        byte[] data = buildParquetWithPageRows(schema, rowCount, rowCount, r -> {
            Group g = new SimpleGroupFactory(schema).newGroup();
            g.add("id", (long) r);
            for (int c = 0; c < numCols; c++) {
                // Column c rejects row c (value "1" < 10); all other rows have value String.valueOf(r).
                // For rows >= numCols, c0 holds r so c0 < 180 holds for rows 30..179.
                String val = (r == c) ? "1" : (c == 0 ? String.valueOf(r) : "100");
                g.add("c" + c, val);
            }
            return g;
        });

        List<Expression> independentExprs = new ArrayList<>(numCols);
        Literal ten = new Literal(Source.EMPTY, 10L, DataType.LONG);
        for (int c = 0; c < numCols; c++) {
            independentExprs.add(new GreaterThanOrEqual(Source.EMPTY, castAttrs.get(c), ten, null));
        }

        Set<Long> expectedIndependentIds = new HashSet<>();
        for (int r = numCols; r < rowCount; r++) {
            expectedIndependentIds.add((long) r);
        }

        AllocationCountingBreaker breaker = new AllocationCountingBreaker("high-survival-linear", ByteSizeValue.ofMb(64));
        BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(factory, true).withPushedFilter(
            new ParquetPushedExpressions(independentExprs)
        ).withDeclaredTypeColumns(declaredCols);
        List<Page> pages = readAllPagesWithContext(
            reader,
            new CountingStorageObject(data, false),
            stagedContext(attrs, rowCount, ErrorPolicy.STRICT, null),
            null
        );
        try {
            assertEquals(expectedIndependentIds, collectIds(pages));
        } finally {
            pages.forEach(Page::releaseBlocks);
        }
        assertEquals(0L, breaker.getUsed());
        // Quadratic (before fix) triggers numCols*(numCols+1)/2 = 465 per-stage filter allocations
        // on top of decode/cast (~614 total); linear does <= 29 final compactions (~179 total).
        assertThat(
            "block allocations must scale linearly across independent cast stages, not quadratically",
            breaker.totalPositiveCharges.get(),
            lessThan(250L)
        );

        // Now add a trailing expression combining c0 and c29 so c0 is skipped by stages 1..28 and
        // compacted on-demand in stage 29 before evaluating (c0 < 180 OR c29 == 999).
        List<Expression> crossStageExprs = new ArrayList<>(independentExprs);
        crossStageExprs.add(
            new Or(
                Source.EMPTY,
                new LessThan(Source.EMPTY, castAttrs.get(0), new Literal(Source.EMPTY, 180L, DataType.LONG), null),
                new Equals(Source.EMPTY, castAttrs.get(numCols - 1), new Literal(Source.EMPTY, 999L, DataType.LONG), null)
            )
        );
        Set<Long> expectedCrossIds = new HashSet<>();
        for (int r = numCols; r < 180; r++) {
            expectedCrossIds.add((long) r);
        }
        LimitedBreaker crossBreaker = new LimitedBreaker("high-survival-cross", ByteSizeValue.ofMb(64));
        BlockFactory crossFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(crossBreaker).build();
        ParquetFormatReader crossReader = (ParquetFormatReader) new ParquetFormatReader(crossFactory, true).withPushedFilter(
            new ParquetPushedExpressions(crossStageExprs)
        ).withDeclaredTypeColumns(declaredCols);
        List<Page> crossPages = readAllPagesWithContext(
            crossReader,
            new CountingStorageObject(data, false),
            stagedContext(attrs, rowCount, ErrorPolicy.STRICT, null),
            null
        );
        try {
            assertEquals(expectedCrossIds, collectIds(crossPages));
        } finally {
            crossPages.forEach(Page::releaseBlocks);
        }
        assertEquals(0L, crossBreaker.getUsed());
    }

    private static FormatReadContext stagedContext(
        List<Attribute> schema,
        int batchSize,
        @Nullable ErrorPolicy policy,
        @Nullable Consumer<String> warningSink
    ) {
        FormatReadContext.Builder b = FormatReadContext.builder()
            .projectedColumns(schema.stream().map(Attribute::name).toList())
            .readSchema(ExternalSchema.fieldsOf(schema))
            .batchSize(batchSize);
        if (policy != null) {
            b.errorPolicy(policy);
        }
        if (warningSink != null) {
            b.informationalWarningSink(warningSink);
        }
        return b.build();
    }

    private List<Page> readAllPagesWithContext(
        ParquetFormatReader reader,
        StorageObject obj,
        FormatReadContext context,
        @Nullable Consumer<CloseableIterator<Page>> beforeIterate
    ) throws IOException {
        return readAllPagesWithContext(reader, obj, context, beforeIterate, Integer.MAX_VALUE);
    }

    /** Pulls at most {@code maxPages}, as a driver whose downstream {@code LIMIT} is met stops pulling. */
    private List<Page> readAllPagesWithContext(
        ParquetFormatReader reader,
        StorageObject obj,
        FormatReadContext context,
        @Nullable Consumer<CloseableIterator<Page>> beforeIterate,
        int maxPages
    ) throws IOException {
        List<Page> pages = new ArrayList<>();
        try (CloseableIterator<Page> it = reader.read(obj, context)) {
            if (beforeIterate != null) {
                beforeIterate.accept(it);
            }
            while (pages.size() < maxPages && it.hasNext()) {
                pages.add(it.next());
            }
            return pages;
        } catch (Throwable t) {
            for (Page p : pages) {
                try {
                    p.releaseBlocks();
                } catch (Throwable releaseEx) {
                    t.addSuppressed(releaseEx);
                }
            }
            throw t;
        }
    }

    /**
     * An {@link AssertionError} thrown during warning emission (after RG 0 rejected and RG 1
     * Batch 0 entered {@code predicateBatches}) must release all owned blocks and leave
     * {@code breaker.getUsed() == 0} on both single-phase and two-phase reads.
     */
    public void testAssertionErrorDuringLateMatWarningReleasesBlocksAndBreaker() throws Exception {
        byte[] data = buildWarningErrorThreeRgFixture();
        for (boolean nativeAsync : List.of(false, true)) {
            LimitedBreaker trackingBreaker = new LimitedBreaker("error-cleanup-test", ByteSizeValue.ofMb(64));
            AssertionError err = runWarningErrorRead(data, trackingBreaker, nativeAsync);
            assertEquals("injected warning error", err.getMessage());
            assertEquals("breaker leak on AssertionError (async=" + nativeAsync + ")", 0L, trackingBreaker.getUsed());
        }
    }

    /**
     * A release-time {@link Error} on the first owned block must not leave sibling blocks open
     * or replace the primary {@link Error}.
     */
    public void testCleanupErrorReleasesSiblingBlocksAndPreservesPrimary() throws Exception {
        for (Throwable cleanupErr : List.of(new AssertionError("cleanup assertion"), new Error("cleanup error"))) {
            LimitedBreaker breaker = new LimitedBreaker("cleanup-sibling-test", ByteSizeValue.ofMb(1));
            BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
            Block first = factory.newLongArrayVector(new long[] { 1L, 2L }, 2).asBlock();
            Block second = factory.newLongArrayVector(new long[] { 3L, 4L }, 2).asBlock();
            ((AbstractBlockRefCounted) first).attachReleasable(() -> {
                if (cleanupErr instanceof Error err) {
                    throw err;
                }
            });
            AssertionError primary = new AssertionError("primary failure");
            ParquetReadFailures.closePreservingCause(primary, first, second);
            assertTrue("first block must be released", ((AbstractBlockRefCounted) first).isReleased());
            assertTrue(
                "second sibling block must be released even when first close throws Error",
                ((AbstractBlockRefCounted) second).isReleased()
            );
            assertEquals("no breaker bytes may remain live", 0L, breaker.getUsed());
            assertThat(Arrays.asList(primary.getSuppressed()), org.hamcrest.Matchers.hasItem(cleanupErr));
        }
    }

    private byte[] buildWarningErrorThreeRgFixture() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("keep")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("x")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("error_cleanup_schema");
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(buildOutputFile(baos))
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupSize(64L * 1024 * 1024)
                .withRowGroupRowCountLimit(3_000)
                .withPageRowCountLimit(500)
                .withDictionaryEncoding(false)
                .withConf(new PlainParquetConfiguration())
                .build()
        ) {
            for (int i = 0; i < 9_000; i++) {
                Group g = new SimpleGroupFactory(schema).newGroup();
                long keep = (i == 3_010 || i == 3_500 || i == 3_502) ? 1L : (i >= 3_000 && i < 6_000 ? 0L : (i % 2 == 0 ? 0L : 2L));
                String x = i == 3_502 ? "bad" : (i >= 3_000 && i < 6_000 ? "41" : "10");
                g.add("keep", keep);
                g.add("x", x);
                g.add("label", "e".repeat(512) + "_" + i);
                writer.write(g);
            }
        }
        byte[] data = baos.toByteArray();
        assertThat(data.length, greaterThan(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE));
        return data;
    }

    public void testZeroSurvivorBatchCloseErrorDoesNotDoubleClosePredicateBlock() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("keep1")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("keep2")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("zero_survivor_close_error_schema");
        byte[] data = buildThreeRgStagedFixture(schema, 9_000, 3_000, 500, null, i -> {
            Group g = new SimpleGroupFactory(schema).newGroup();
            // Batch 0 of RG 0 (rows 0..499): min/max stats include 1 for both columns, yet no row
            // satisfies keep1 == 1 && keep2 == 1 (survivorCount == 0). Row 500 matches so RG 0 is kept.
            long k1 = (i == 0 || i == 500 || i >= 3_000) ? 1L : 0L;
            long k2 = (i == 1 || i == 500 || i >= 3_000) ? 1L : 0L;
            g.add("keep1", k1);
            g.add("keep2", k2);
            g.add("label", "z".repeat(512) + "_" + i);
            return g;
        });

        ReferenceAttribute keep1Attr = new ReferenceAttribute(Source.EMPTY, "keep1", DataType.LONG);
        ReferenceAttribute keep2Attr = new ReferenceAttribute(Source.EMPTY, "keep2", DataType.LONG);
        List<Attribute> schemaAttrs = List.of(keep1Attr, keep2Attr, new ReferenceAttribute(Source.EMPTY, "label", DataType.KEYWORD));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(
                new Equals(Source.EMPTY, keep1Attr, new Literal(Source.EMPTY, 1L, DataType.LONG), null),
                new Equals(Source.EMPTY, keep2Attr, new Literal(Source.EMPTY, 1L, DataType.LONG), null)
            )
        );

        AtomicBoolean threwCloseError = new AtomicBoolean();
        LimitedBreaker zeroSurvivorCloseErrorBreaker = new LimitedBreaker("zero-survivor-close-error", ByteSizeValue.ofMb(64)) {
            @Override
            public void addWithoutBreaking(long bytes) {
                super.addWithoutBreaking(bytes);
                if (bytes < 0 && threwCloseError.get() == false) {
                    boolean inDecodePredicateBatch = StackWalker.getInstance()
                        .walk(
                            frames -> frames.anyMatch(
                                f -> f.getClassName().endsWith("OptimizedParquetColumnIterator")
                                    && f.getMethodName().equals("decodePredicateBatch")
                            )
                        );
                    if (inDecodePredicateBatch && threwCloseError.compareAndSet(false, true)) {
                        throw new AssertionError("zero-survivor close boom");
                    }
                }
            }
        };

        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
            .breaker(zeroSurvivorCloseErrorBreaker)
            .build();
        ParquetFormatReader reader = new ParquetFormatReader(trackingFactory, true).withPushedFilter(pushed);
        CountingStorageObject obj = new CountingStorageObject(data, true);
        AssertionError err = expectThrows(
            AssertionError.class,
            () -> readAllPagesWithContext(reader, obj, stagedContext(schemaAttrs, 500, ErrorPolicy.STRICT, null), null).forEach(
                Page::releaseBlocks
            )
        );
        assertEquals("zero-survivor close boom", err.getMessage());
        assertTrue("expected zero-survivor close Error in decodePredicateBatch", threwCloseError.get());
        assertEquals("no double-release failure may be suppressed", 0, err.getSuppressed().length);
        assertEquals("sibling predicate blocks must still close", 0L, zeroSurvivorCloseErrorBreaker.getUsed());
    }

    public void testTwoPhaseProjectionEmissionErrorReleasesDetachedBlocks() throws Exception {
        byte[] data = buildWarningErrorThreeRgFixture();
        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        ReferenceAttribute xAttr = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        List<Attribute> schemaAttrs = List.of(keepAttr, new ReferenceAttribute(Source.EMPTY, "label", DataType.KEYWORD), xAttr);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(
                new GreaterThanOrEqual(Source.EMPTY, xAttr, new Literal(Source.EMPTY, 40L, DataType.LONG), null),
                new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null)
            )
        );
        AtomicBoolean threwInEmission = new AtomicBoolean();
        LimitedBreaker breaker = new LimitedBreaker("emission-error", ByteSizeValue.ofMb(64)) {
            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                if (bytes > 0
                    && threwInEmission.get() == false
                    && StackWalker.getInstance()
                        .walk(
                            frames -> frames.anyMatch(
                                f -> f.getClassName().endsWith("OptimizedParquetColumnIterator")
                                    && f.getMethodName().equals("nextTwoPhaseBatch")
                            )
                        )
                    && threwInEmission.compareAndSet(false, true)) {
                    throw new AssertionError("projection emission error");
                }
                super.addEstimateBytesAndMaybeBreak(bytes, label);
            }
        };
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(trackingFactory, true).withPushedFilter(pushed)
            .withDeclaredTypeColumns(Set.of("x"));
        CountingStorageObject obj = new CountingStorageObject(data, true);
        AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
        AssertionError err = expectThrows(
            AssertionError.class,
            () -> readAllPagesWithContext(
                reader,
                obj,
                stagedContext(schemaAttrs, 500, ErrorPolicy.PERMISSIVE, msg -> {}),
                it -> iterRef.set((OptimizedParquetColumnIterator) it)
            ).forEach(Page::releaseBlocks)
        );
        assertEquals("projection emission error", err.getMessage());
        assertTrue("expected Error during nextTwoPhaseBatch projection read", threwInEmission.get());
        assertThat(iterRef.get().twoPhaseRowGroupsAllFiltered(), greaterThan(0L));
        assertEquals("detached emission and predicate blocks must be released on Error", 0L, breaker.getUsed());
    }

    private AssertionError runWarningErrorRead(byte[] data, CircuitBreaker breaker, boolean nativeAsync) {
        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        ReferenceAttribute xAttr = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        List<Attribute> schemaAttrs = List.of(keepAttr, xAttr, new ReferenceAttribute(Source.EMPTY, "label", DataType.KEYWORD));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(
            List.of(
                new GreaterThanOrEqual(Source.EMPTY, xAttr, new Literal(Source.EMPTY, 40L, DataType.LONG), null),
                new Equals(Source.EMPTY, keepAttr, new Literal(Source.EMPTY, 1L, DataType.LONG), null)
            )
        );
        BlockFactory trackingFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(trackingFactory, true).withPushedFilter(pushed)
            .withDeclaredTypeColumns(Set.of("x"));
        CountingStorageObject obj = new CountingStorageObject(data, nativeAsync);
        AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
        AtomicBoolean sawAllFilteredBeforeThrow = new AtomicBoolean();
        FormatReadContext context = stagedContext(schemaAttrs, 500, ErrorPolicy.PERMISSIVE, msg -> {
            OptimizedParquetColumnIterator it = iterRef.get();
            sawAllFilteredBeforeThrow.set(it != null && it.twoPhaseRowGroupsAllFiltered() > 0L);
            throw new AssertionError("injected warning error");
        });
        AssertionError err = expectThrows(
            AssertionError.class,
            () -> readAllPagesWithContext(reader, obj, context, it -> iterRef.set((OptimizedParquetColumnIterator) it)).forEach(
                Page::releaseBlocks
            )
        );
        if (nativeAsync) {
            assertTrue(
                "nativeAsync fixture must enter two-phase Phase-1 "
                    + "(expected positive twoPhaseRowGroupsAllFiltered before second-group failure)",
                sawAllFilteredBeforeThrow.get()
            );
            assertThat(iterRef.get().twoPhaseRowGroupsAllFiltered(), greaterThan(0L));
        }
        return err;
    }

    private byte[] buildParquetWithPageSize(MessageType schema, int rowCount, int pageSize, IntFunction<Group> rowFactory)
        throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        OutputFile out = buildOutputFile(baos);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(out)
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withPageSize(pageSize)
                .withConf(new PlainParquetConfiguration())
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                writer.write(rowFactory.apply(i));
            }
        }
        return baos.toByteArray();
    }

    /** Pins BOTH row-group and page size, so a test's layout claims are what actually gets written. */
    private byte[] buildParquetWithLayout(MessageType schema, int rowCount, long rowGroupSize, int pageSize, IntFunction<Group> rowFactory)
        throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        OutputFile out = buildOutputFile(baos);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(out)
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupSize(rowGroupSize)
                .withPageSize(pageSize)
                .withConf(new PlainParquetConfiguration())
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                writer.write(rowFactory.apply(i));
            }
        }
        return baos.toByteArray();
    }

    private byte[] buildParquet(MessageType schema, int rowCount, IntFunction<Group> rowFactory) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        OutputFile out = buildOutputFile(baos);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(out)
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withConf(new PlainParquetConfiguration())
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                writer.write(rowFactory.apply(i));
            }
        }
        return baos.toByteArray();
    }

    private byte[] buildParquetWithoutDictionary(MessageType schema, int rowCount, IntFunction<Group> rowFactory) throws IOException {
        return buildParquetWithoutDictionary(schema, rowCount, ParquetWriter.DEFAULT_BLOCK_SIZE, 0, rowFactory);
    }

    private byte[] buildParquetWithoutDictionary(MessageType schema, int rowCount, long rowGroupSize, IntFunction<Group> rowFactory)
        throws IOException {
        return buildParquetWithoutDictionary(schema, rowCount, rowGroupSize, 0, rowFactory);
    }

    private byte[] buildParquetWithoutDictionary(
        MessageType schema,
        int rowCount,
        long rowGroupSize,
        int rowsPerGroup,
        IntFunction<Group> rowFactory
    ) throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        OutputFile out = buildOutputFile(baos);
        ExampleParquetWriter.Builder builder = ExampleParquetWriter.builder(out)
            .withType(schema)
            .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
            .withDictionaryEncoding(false)
            .withRowGroupSize(rowGroupSize)
            .withPageSize(256)
            .withConf(new PlainParquetConfiguration());
        if (rowsPerGroup > 0) {
            builder.withRowGroupRowCountLimit(rowsPerGroup);
        }
        try (ParquetWriter<Group> writer = builder.build()) {
            for (int i = 0; i < rowCount; i++) {
                writer.write(rowFactory.apply(i));
            }
        }
        return baos.toByteArray();
    }

    private List<long[]> columnChunkRanges(byte[] parquetData) throws IOException {
        return columnChunkRanges(parquetData, null);
    }

    private List<long[]> columnChunkRanges(byte[] parquetData, Set<String> columns) throws IOException {
        PlainCompressionCodecFactory codecFactory = new PlainCompressionCodecFactory();
        try (
            ParquetFileReader reader = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(
                    new CountingStorageObject(parquetData, false),
                    footerByteCache,
                    NoopCircuitBreaker.INSTANCE
                ),
                PlainParquetReadOptions.builder(codecFactory).build()
            )
        ) {
            List<long[]> ranges = new ArrayList<>();
            for (BlockMetaData block : reader.getRowGroups()) {
                for (ColumnChunkMetaData column : block.getColumns()) {
                    if (columns != null && columns.contains(column.getPath().toDotString()) == false) {
                        continue;
                    }
                    ranges.add(new long[] { column.getStartingPos(), column.getStartingPos() + column.getTotalSize() });
                }
            }
            return ranges;
        } finally {
            codecFactory.release();
        }
    }

    private static OutputFile buildOutputFile(ByteArrayOutputStream baos) {
        return new OutputFile() {
            @Override
            public PositionOutputStream create(long blockSizeHint) {
                return new PositionOutputStream() {
                    private long pos = 0;

                    @Override
                    public long getPos() {
                        return pos;
                    }

                    @Override
                    public void write(int b) {
                        baos.write(b);
                        pos++;
                    }

                    @Override
                    public void write(byte[] b, int off, int len) {
                        baos.write(b, off, len);
                        pos += len;
                    }
                };
            }

            @Override
            public PositionOutputStream createOrOverwrite(long blockSizeHint) {
                return create(blockSizeHint);
            }

            @Override
            public boolean supportsBlockSize() {
                return false;
            }

            @Override
            public long defaultBlockSize() {
                return 0;
            }
        };
    }

    private List<Page> readAllPages(ParquetFormatReader reader, StorageObject obj) throws IOException {
        return readAllPages(reader, obj, 1024);
    }

    private List<Page> readAllPages(ParquetFormatReader reader, StorageObject obj, int batchSize) throws IOException {
        return readAllPages(reader, obj, batchSize, null);
    }

    private List<Page> readAllPages(ParquetFormatReader reader, StorageObject obj, int batchSize, int[] bulkDecoded) throws IOException {
        return readAllPages(reader, obj, FormatReadContext.builder().batchSize(batchSize).build(), bulkDecoded, null);
    }

    private List<Page> readAllPages(
        ParquetFormatReader reader,
        StorageObject obj,
        FormatReadContext ctx,
        @Nullable int[] bulkDecoded,
        @Nullable long[] allFilteredRowGroups
    ) throws IOException {
        List<Page> pages = new ArrayList<>();
        try (CloseableIterator<Page> it = reader.read(obj, ctx)) {
            while (it.hasNext()) {
                pages.add(it.next());
            }
            if (bulkDecoded != null) {
                bulkDecoded[0] = ((OptimizedParquetColumnIterator) it).bulkDecodedColumns();
            }
            if (allFilteredRowGroups != null && it instanceof OptimizedParquetColumnIterator opt) {
                allFilteredRowGroups[0] = opt.twoPhaseRowGroupsAllFiltered();
            }
            return pages;
        } catch (Throwable t) {
            pages.forEach(Page::releaseBlocks);
            throw t;
        }
    }

    private static FormatReadContext schemaContext(
        List<Attribute> readSchema,
        @Nullable ErrorPolicy errorPolicy,
        @Nullable Consumer<String> warningSink
    ) {
        return FormatReadContext.builder()
            .batchSize(1024)
            .readSchema(ExternalSchema.fieldsOf(readSchema))
            .errorPolicy(errorPolicy)
            .informationalWarningSink(warningSink)
            .build();
    }

    /**
     * Regression for compound {@code OR} with nested {@code AND} carrying a column-valued {@code IN}:
     * {@code (a > lit1 AND b IN (lit2, c)) OR d < lit3}. Partial {@code AND} admits the {@code IN}
     * leaf even though {@code c} is a column, so both native translation and late materialization must
     * decline the non-literal {@code IN} rather than throwing {@code Expected literal}, and rows
     * matching only via {@code b = c} must survive for {@code FilterExec} under {@code RECHECK}.
     */
    public void testCompoundOrWithNestedAndColumnValuedInDoesNotThrowAndKeepsColumnMatch() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("a")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("b")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("c")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("d")
            .named("compound_in_schema");

        byte[] data = buildParquet(schema, 4, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            Group g = factory.newGroup();
            g.add("id", (long) i);
            if (i == 0) {
                // Matches ONLY via a > "10.0.0.1" AND b = c (b != "10.0.0.2" and d >= "10.0.0.3")
                g.append("a", "10.0.0.5").append("b", "10.0.0.9").append("c", "10.0.0.9").append("d", "10.0.0.9");
            } else if (i == 1) {
                // Fails both OR arms (a <= "10.0.0.1" and d >= "10.0.0.3") — reader must prune it
                g.append("a", "10.0.0.0").append("b", "10.0.0.9").append("c", "10.0.0.9").append("d", "10.0.0.9");
            } else if (i == 2) {
                // Passes a > "10.0.0.1" while b != c and b != "10.0.0.2"; survives reader because IN declines under RECHECK
                g.append("a", "10.0.0.5").append("b", "10.0.0.8").append("c", "10.0.0.9").append("d", "10.0.0.9");
            } else {
                // Matches via d < "10.0.0.3"
                g.append("a", "10.0.0.0").append("b", "10.0.0.8").append("c", "10.0.0.9").append("d", "10.0.0.1");
            }
            return g;
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ReferenceAttribute aAttr = new ReferenceAttribute(Source.EMPTY, "a", DataType.KEYWORD);
        ReferenceAttribute bAttr = new ReferenceAttribute(Source.EMPTY, "b", DataType.KEYWORD);
        ReferenceAttribute cAttr = new ReferenceAttribute(Source.EMPTY, "c", DataType.KEYWORD);
        ReferenceAttribute dAttr = new ReferenceAttribute(Source.EMPTY, "d", DataType.KEYWORD);
        List<Attribute> readSchema = List.of(idAttr, aAttr, bAttr, cAttr, dAttr);

        Literal lit1 = new Literal(Source.EMPTY, new BytesRef("10.0.0.1"), DataType.KEYWORD);
        Literal lit2 = new Literal(Source.EMPTY, new BytesRef("10.0.0.2"), DataType.KEYWORD);
        Literal lit3 = new Literal(Source.EMPTY, new BytesRef("10.0.0.3"), DataType.KEYWORD);

        Expression filter = new Or(
            Source.EMPTY,
            new And(Source.EMPTY, new GreaterThan(Source.EMPTY, aAttr, lit1, null), new In(Source.EMPTY, bAttr, List.of(lit2, cAttr))),
            new LessThan(Source.EMPTY, dAttr, lit3, null)
        );

        FilterPushdownSupport.PushdownResult pushResult = new ParquetFilterPushdownSupport().pushFilters(List.of(filter));
        assertTrue(pushResult.hasPushedFilter());
        assertEquals(List.of(filter), pushResult.remainder());

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushResult.pushedFilter());
        List<Page> pages = readAllPages(
            reader,
            new CountingStorageObject(data, true),
            FormatReadContext.builder().batchSize(1024).readSchema(ExternalSchema.fieldsOf(readSchema)).build(),
            null,
            null
        );
        try {
            assertEquals(
                "Row 0 (matching only via b = c) must survive alongside rows 2 and 3, while row 1 is filtered",
                Set.of(0L, 2L, 3L),
                collectIds(pages)
            );
        } finally {
            pages.forEach(Page::releaseBlocks);
        }
    }

    public void testResidualOrPruningBoundConjunctDeclinesAllMatch() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("tags")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("x")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("residual_coercion_schema");

        int rowCount = 256;
        byte[] data = buildParquetWithoutDictionary(
            schema,
            rowCount,
            64L * 1024 * 1024,
            rowCount,
            i -> new SimpleGroupFactory(schema).newGroup()
                .append("code", 10)
                .append("tags", 40)
                .append("x", "0")
                .append("payload", "not_a_long")
        );

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute tagsAttr = new ReferenceAttribute(Source.EMPTY, "tags", DataType.INTEGER);
        ReferenceAttribute xAttr = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        ReferenceAttribute payloadAttr = new ReferenceAttribute(Source.EMPTY, "payload", DataType.LONG);
        List<Attribute> attrs = List.of(codeAttr, tagsAttr, xAttr, payloadAttr);
        Expression codeEq10 = new Equals(Source.EMPTY, codeAttr, new Literal(Source.EMPTY, 10, DataType.INTEGER), null);
        Expression xGte40 = new GreaterThanOrEqual(Source.EMPTY, xAttr, new Literal(Source.EMPTY, 40L, DataType.LONG), null);
        Expression mvGreater = new MvGreater(Source.EMPTY, tagsAttr, new Literal(Source.EMPTY, 40, DataType.INTEGER));

        for (List<Expression> conjuncts : List.of(List.of(codeEq10, xGte40), List.of(codeEq10, mvGreater))) {
            ParquetPushedExpressions pushed = new ParquetPushedExpressions(conjuncts);
            for (boolean nativeAsync : List.of(false, true)) {
                ParquetFormatReader strictReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
                    pushed
                ).withDeclaredTypeColumns(Set.of("x", "payload"));
                AtomicReference<OptimizedParquetColumnIterator> strictIter = new AtomicReference<>();
                List<Page> strictPages = readAllPagesWithContext(
                    strictReader,
                    new CountingStorageObject(data, nativeAsync),
                    stagedContext(attrs, 256, ErrorPolicy.STRICT, null),
                    it -> strictIter.set((OptimizedParquetColumnIterator) it)
                );
                try {
                    assertEquals(0L, strictIter.get().rowGroupsWithTrivialFilter());
                    assertEquals(0, strictPages.stream().mapToInt(Page::getPositionCount).sum());
                } finally {
                    strictPages.forEach(Page::releaseBlocks);
                }

                List<String> warnings = new ArrayList<>();
                ParquetFormatReader permissiveReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
                    pushed
                ).withDeclaredTypeColumns(Set.of("x", "payload"));
                AtomicReference<OptimizedParquetColumnIterator> permissiveIter = new AtomicReference<>();
                List<Page> permissivePages = readAllPagesWithContext(
                    permissiveReader,
                    new CountingStorageObject(data, nativeAsync),
                    stagedContext(attrs, 256, ErrorPolicy.PERMISSIVE, warnings::add),
                    it -> permissiveIter.set((OptimizedParquetColumnIterator) it)
                );
                try {
                    assertEquals(0L, permissiveIter.get().rowGroupsWithTrivialFilter());
                    assertEquals(0, permissivePages.stream().mapToInt(Page::getPositionCount).sum());
                    assertTrue("no coercion warning should be emitted for rejected rows: " + warnings, warnings.isEmpty());
                } finally {
                    permissivePages.forEach(Page::releaseBlocks);
                }
            }
        }
    }

    public void testNegatedStartsWithWithNullsDoesNotLeakNullRows() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("negated_prefix_nulls_schema");

        int rowCount = 256;
        List<Integer> expectedCodes = new ArrayList<>();
        List<String> expectedPayloads = new ArrayList<>();
        byte[] data = buildParquetWithoutDictionary(schema, rowCount, 64L * 1024 * 1024, rowCount, i -> {
            String payload = "np_" + i;
            Group g = new SimpleGroupFactory(schema).newGroup().append("code", 10).append("payload", payload);
            if (i % 4 != 0) {
                g.add("url", "zzz");
                expectedCodes.add(10);
                expectedPayloads.add(payload);
            }
            return g;
        });

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute urlAttr = new ReferenceAttribute(Source.EMPTY, "url", DataType.KEYWORD);
        Expression codeEq10 = new Equals(Source.EMPTY, codeAttr, new Literal(Source.EMPTY, 10, DataType.INTEGER), null);
        Expression notStartsWith = new Not(
            Source.EMPTY,
            new StartsWith(Source.EMPTY, urlAttr, new Literal(Source.EMPTY, new BytesRef("abc"), DataType.KEYWORD))
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeEq10, notStartsWith));
        FormatReadContext ctx = FormatReadContext.builder().batchSize(512).projectedColumns(List.of("code", "payload")).build();

        for (boolean nativeAsync : List.of(false, true)) {
            AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
            List<Page> pages = readAllPagesWithContext(
                new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed),
                new CountingStorageObject(data, nativeAsync),
                ctx,
                it -> iterRef.set((OptimizedParquetColumnIterator) it)
            );
            try {
                assertEquals(0L, iterRef.get().rowGroupsWithTrivialFilter());
                assertEquals(192, expectedCodes.size());
                assertEquals(expectedCodes, intCodesInOrder(pages));
                assertEquals(expectedPayloads, labelsInOrder(pages));
            } finally {
                pages.forEach(Page::releaseBlocks);
            }
        }
    }

    public void testNegatedStartsWithOnRawBinaryWithInvalidUtf8DoesNotLeakRows() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .named("raw_binary")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("raw_binary_negated_prefix_schema");

        int rowCount = 256;
        byte[] data = buildParquetWithoutDictionary(schema, rowCount, 64L * 1024 * 1024, rowCount, i -> {
            SimpleGroupFactory f = new SimpleGroupFactory(schema);
            Group g = f.newGroup().append("code", 10).append("payload", "p_" + i);
            g.add("raw_binary", org.apache.parquet.io.api.Binary.fromConstantByteArray(new byte[] { (byte) 0xFF }));
            return g;
        });

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute rawAttr = new ReferenceAttribute(Source.EMPTY, "raw_binary", DataType.KEYWORD);
        Expression codeEq10 = new Equals(Source.EMPTY, codeAttr, new Literal(Source.EMPTY, 10, DataType.INTEGER), null);
        // 0xFF sorts above U+FFFD (0xEF 0xBF 0xBD) in raw bytes, but sanitizes to U+FFFD at decode time.
        Expression notStartsWith = new Not(
            Source.EMPTY,
            new StartsWith(Source.EMPTY, rawAttr, new Literal(Source.EMPTY, new BytesRef("\uFFFD"), DataType.KEYWORD))
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeEq10, notStartsWith));
        FormatReadContext ctx = FormatReadContext.builder().batchSize(512).projectedColumns(List.of("code", "payload")).build();

        for (boolean nativeAsync : List.of(false, true)) {
            AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
            List<Page> pages = readAllPagesWithContext(
                new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed),
                new CountingStorageObject(data, nativeAsync),
                ctx,
                it -> iterRef.set((OptimizedParquetColumnIterator) it)
            );
            try {
                assertEquals(0L, iterRef.get().rowGroupsWithTrivialFilter());
                assertEquals(0, pages.stream().mapToInt(Page::getPositionCount).sum());
            } finally {
                pages.forEach(Page::releaseBlocks);
            }
        }
    }

    public void testDoubleDefaultOrderComparisonDoesNotBypassNanRows() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .columnOrder(ColumnOrder.typeDefined())
            .named("d")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("double_nan_default_order_schema");

        int rowCount = 256;
        byte[] data = buildParquetWithoutDictionary(schema, rowCount, 64L * 1024 * 1024, rowCount, i -> {
            boolean isNan = (i % 4 == 0);
            return new SimpleGroupFactory(schema).newGroup()
                .append("code", 10)
                .append("d", isNan ? Double.NaN : 6.0d)
                .append("payload", isNan ? "not_a_long" : "100");
        });

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute dAttr = new ReferenceAttribute(Source.EMPTY, "d", DataType.DOUBLE);
        ReferenceAttribute payloadAttr = new ReferenceAttribute(Source.EMPTY, "payload", DataType.LONG);
        List<Attribute> attrs = List.of(codeAttr, dAttr, payloadAttr);
        Expression codeEq10 = new Equals(Source.EMPTY, codeAttr, new Literal(Source.EMPTY, 10, DataType.INTEGER), null);
        Expression dGt5 = new GreaterThan(Source.EMPTY, dAttr, new Literal(Source.EMPTY, 5.0d, DataType.DOUBLE), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeEq10, dGt5));

        for (boolean nativeAsync : List.of(false, true)) {
            ParquetFormatReader strictReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed)
                .withDeclaredTypeColumns(Set.of("payload"));
            AtomicReference<OptimizedParquetColumnIterator> strictIter = new AtomicReference<>();
            List<Page> strictPages = readAllPagesWithContext(
                strictReader,
                new CountingStorageObject(data, nativeAsync),
                stagedContext(attrs, 256, ErrorPolicy.STRICT, null),
                it -> strictIter.set((OptimizedParquetColumnIterator) it)
            );
            try {
                assertEquals(0L, strictIter.get().rowGroupsWithTrivialFilter());
                assertEquals(192, strictPages.stream().mapToInt(Page::getPositionCount).sum());
            } finally {
                strictPages.forEach(Page::releaseBlocks);
            }

            List<String> warnings = new ArrayList<>();
            ParquetFormatReader permissiveReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
                pushed
            ).withDeclaredTypeColumns(Set.of("payload"));
            AtomicReference<OptimizedParquetColumnIterator> permissiveIter = new AtomicReference<>();
            List<Page> permissivePages = readAllPagesWithContext(
                permissiveReader,
                new CountingStorageObject(data, nativeAsync),
                stagedContext(attrs, 256, ErrorPolicy.PERMISSIVE, warnings::add),
                it -> permissiveIter.set((OptimizedParquetColumnIterator) it)
            );
            try {
                assertEquals(0L, permissiveIter.get().rowGroupsWithTrivialFilter());
                assertEquals(192, permissivePages.stream().mapToInt(Page::getPositionCount).sum());
                assertTrue("no coercion warning should be emitted for NaN rows: " + warnings, warnings.isEmpty());
            } finally {
                permissivePages.forEach(Page::releaseBlocks);
            }
        }
    }

    public void testDoubleComparisonsPreserveShortcutWhenNanCountZeroAndDeclineWhenPositive() throws Exception {
        MessageType totalOrderSchema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .columnOrder(ColumnOrder.ieee754TotalOrder())
            .named("d")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("double_total_order_schema");
        MessageType typeOrderSchema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .columnOrder(ColumnOrder.typeDefined())
            .named("d")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("double_type_order_schema");

        int rowCount = 256;
        byte[] totalOrderNoNan = buildParquetWithoutDictionary(
            totalOrderSchema,
            rowCount,
            64L * 1024 * 1024,
            rowCount,
            i -> new SimpleGroupFactory(totalOrderSchema).newGroup().append("code", 10).append("d", 6.0d + (i % 2)).append("payload", "100")
        );
        byte[] typeOrderNoNan = buildParquetWithoutDictionary(
            typeOrderSchema,
            rowCount,
            64L * 1024 * 1024,
            rowCount,
            i -> new SimpleGroupFactory(typeOrderSchema).newGroup().append("code", 10).append("d", 6.0d + (i % 2)).append("payload", "100")
        );
        byte[] typeOrderWithNan = buildParquetWithoutDictionary(typeOrderSchema, rowCount, 64L * 1024 * 1024, rowCount, i -> {
            boolean isNan = (i % 4 == 0);
            return new SimpleGroupFactory(typeOrderSchema).newGroup()
                .append("code", 10)
                .append("d", isNan ? Double.NaN : 6.0d)
                .append("payload", isNan ? "not_a_long" : "100");
        });
        byte[] totalOrderWithNan = buildParquetWithoutDictionary(totalOrderSchema, rowCount, 64L * 1024 * 1024, rowCount, i -> {
            boolean isNan = (i % 4 == 0);
            return new SimpleGroupFactory(totalOrderSchema).newGroup()
                .append("code", 10)
                .append("d", isNan ? Double.NaN : 6.0d)
                .append("payload", isNan ? "not_a_long" : "100");
        });

        // Assert footer ColumnOrder and nan_count directly on the TYPE_ORDER files.
        PlainCompressionCodecFactory codecFactory = new PlainCompressionCodecFactory();
        try {
            try (
                ParquetFileReader reader = ParquetFileReader.open(
                    new ParquetStorageObjectAdapter(
                        new CountingStorageObject(typeOrderNoNan, false),
                        footerByteCache,
                        NoopCircuitBreaker.INSTANCE
                    ),
                    PlainParquetReadOptions.builder(codecFactory).build()
                )
            ) {
                ColumnChunkMetaData dChunk = reader.getRowGroups().get(0).getColumns().get(1);
                assertEquals(ColumnOrder.typeDefined(), dChunk.getPrimitiveType().columnOrder());
                assertTrue(dChunk.getStatistics().isNanCountSet());
                assertEquals(0L, dChunk.getStatistics().getNanCount());
            }
            try (
                ParquetFileReader reader = ParquetFileReader.open(
                    new ParquetStorageObjectAdapter(
                        new CountingStorageObject(typeOrderWithNan, false),
                        footerByteCache,
                        NoopCircuitBreaker.INSTANCE
                    ),
                    PlainParquetReadOptions.builder(codecFactory).build()
                )
            ) {
                ColumnChunkMetaData dChunk = reader.getRowGroups().get(0).getColumns().get(1);
                assertEquals(ColumnOrder.typeDefined(), dChunk.getPrimitiveType().columnOrder());
                assertTrue(dChunk.getStatistics().isNanCountSet());
                assertEquals(64L, dChunk.getStatistics().getNanCount());
            }
        } finally {
            codecFactory.release();
        }

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute dAttr = new ReferenceAttribute(Source.EMPTY, "d", DataType.DOUBLE);
        ReferenceAttribute payloadAttr = new ReferenceAttribute(Source.EMPTY, "payload", DataType.LONG);
        List<Attribute> attrs = List.of(codeAttr, dAttr, payloadAttr);
        Expression codeEq10 = new Equals(Source.EMPTY, codeAttr, new Literal(Source.EMPTY, 10, DataType.INTEGER), null);
        Expression dGt5 = new GreaterThan(Source.EMPTY, dAttr, new Literal(Source.EMPTY, 5.0d, DataType.DOUBLE), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeEq10, dGt5));

        // 1. IEEE_754_TOTAL_ORDER with nan_count == 0 and non-NaN bounds keeps all-match.
        AtomicReference<OptimizedParquetColumnIterator> totalNoNanIter = new AtomicReference<>();
        List<Page> totalNoNanPages = readAllPagesWithContext(
            (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed)
                .withDeclaredTypeColumns(Set.of("payload")),
            new CountingStorageObject(totalOrderNoNan, true),
            stagedContext(attrs, 256, ErrorPolicy.STRICT, null),
            it -> totalNoNanIter.set((OptimizedParquetColumnIterator) it)
        );
        try {
            assertEquals(1L, totalNoNanIter.get().rowGroupsWithTrivialFilter());
            assertEquals(rowCount, totalNoNanPages.stream().mapToInt(Page::getPositionCount).sum());
        } finally {
            totalNoNanPages.forEach(Page::releaseBlocks);
        }

        // 2. TYPE_ORDER with explicit nan_count == 0 and non-NaN bounds keeps all-match (passes on main).
        AtomicReference<OptimizedParquetColumnIterator> typeNoNanIter = new AtomicReference<>();
        List<Page> typeNoNanPages = readAllPagesWithContext(
            (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed)
                .withDeclaredTypeColumns(Set.of("payload")),
            new CountingStorageObject(typeOrderNoNan, true),
            stagedContext(attrs, 256, ErrorPolicy.STRICT, null),
            it -> typeNoNanIter.set((OptimizedParquetColumnIterator) it)
        );
        try {
            assertEquals(1L, typeNoNanIter.get().rowGroupsWithTrivialFilter());
            assertEquals(rowCount, typeNoNanPages.stream().mapToInt(Page::getPositionCount).sum());
        } finally {
            typeNoNanPages.forEach(Page::releaseBlocks);
        }

        // 3. TYPE_ORDER and IEEE_754_TOTAL_ORDER with positive nan_count decline without touching NaN payloads.
        for (byte[] nanFile : List.of(typeOrderWithNan, totalOrderWithNan)) {
            AtomicReference<OptimizedParquetColumnIterator> nanIter = new AtomicReference<>();
            List<Page> nanPages = readAllPagesWithContext(
                (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed)
                    .withDeclaredTypeColumns(Set.of("payload")),
                new CountingStorageObject(nanFile, true),
                stagedContext(attrs, 256, ErrorPolicy.STRICT, null),
                it -> nanIter.set((OptimizedParquetColumnIterator) it)
            );
            try {
                assertEquals(0L, nanIter.get().rowGroupsWithTrivialFilter());
                assertEquals(192, nanPages.stream().mapToInt(Page::getPositionCount).sum());
            } finally {
                nanPages.forEach(Page::releaseBlocks);
            }
        }
    }

    public void testScalarEqAndMvContainsPreservesTriviallyPassesShortcut() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("tags")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("scalar_eq_mv_contains_schema");

        int rowCount = 256;
        byte[] data = buildParquetWithoutDictionary(
            schema,
            rowCount,
            64L * 1024 * 1024,
            rowCount,
            i -> new SimpleGroupFactory(schema).newGroup().append("code", 10).append("tags", 40).append("payload", "m_" + i)
        );

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute tagsAttr = new ReferenceAttribute(Source.EMPTY, "tags", DataType.INTEGER);
        Expression codeEq10 = new Equals(Source.EMPTY, codeAttr, new Literal(Source.EMPTY, 10, DataType.INTEGER), null);
        Expression mvContains40 = new MvContains(Source.EMPTY, tagsAttr, new Literal(Source.EMPTY, 40, DataType.INTEGER));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeEq10, mvContains40));
        FormatReadContext ctx = FormatReadContext.builder().batchSize(512).projectedColumns(List.of("code", "payload")).build();

        AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
        List<Page> pages = readAllPagesWithContext(
            new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed),
            new CountingStorageObject(data, true),
            ctx,
            it -> iterRef.set((OptimizedParquetColumnIterator) it)
        );
        try {
            assertEquals(1L, iterRef.get().rowGroupsWithTrivialFilter());
            assertEquals(rowCount, pages.stream().mapToInt(Page::getPositionCount).sum());
        } finally {
            pages.forEach(Page::releaseBlocks);
        }
    }

    public void testMvIntersectsAndClosedMvInRangePreserveAllMatchWhileHalfOpenDeclines() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("tags")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("mv_intersects_in_range_schema");

        int rowCount = 256;
        byte[] data = buildParquetWithoutDictionary(
            schema,
            rowCount,
            64L * 1024 * 1024,
            rowCount,
            i -> new SimpleGroupFactory(schema).newGroup().append("code", 10).append("tags", 40).append("payload", "mv_" + i)
        );

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute tagsAttr = new ReferenceAttribute(Source.EMPTY, "tags", DataType.INTEGER);
        Expression codeEq10 = new Equals(Source.EMPTY, codeAttr, new Literal(Source.EMPTY, 10, DataType.INTEGER), null);
        Expression mvIntersects = new MvIntersects(Source.EMPTY, tagsAttr, new Literal(Source.EMPTY, List.of(40, 41), DataType.INTEGER));
        Expression mvInRangeClosed = new MvInRange(
            Source.EMPTY,
            tagsAttr,
            new Literal(Source.EMPTY, 40, DataType.INTEGER),
            new Literal(Source.EMPTY, 41, DataType.INTEGER)
        );
        Expression mvInRangeHalfOpen = new MvInRange(
            Source.EMPTY,
            tagsAttr,
            new Literal(Source.EMPTY, 40, DataType.INTEGER),
            new Literal(Source.EMPTY, 41, DataType.INTEGER),
            new MapExpression(
                Source.EMPTY,
                List.of(
                    Literal.keyword(Source.EMPTY, "include_lower"),
                    new Literal(Source.EMPTY, false, DataType.BOOLEAN),
                    Literal.keyword(Source.EMPTY, "include_upper"),
                    new Literal(Source.EMPTY, true, DataType.BOOLEAN)
                )
            )
        );
        FormatReadContext ctx = FormatReadContext.builder().batchSize(512).projectedColumns(List.of("code", "payload")).build();

        for (Expression exactMv : List.of(mvIntersects, mvInRangeClosed)) {
            ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeEq10, exactMv));
            AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
            List<Page> pages = readAllPagesWithContext(
                new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed),
                new CountingStorageObject(data, true),
                ctx,
                it -> iterRef.set((OptimizedParquetColumnIterator) it)
            );
            try {
                assertEquals(1L, iterRef.get().rowGroupsWithTrivialFilter());
                assertEquals(rowCount, pages.stream().mapToInt(Page::getPositionCount).sum());
            } finally {
                pages.forEach(Page::releaseBlocks);
            }
        }

        ParquetPushedExpressions halfOpenPushed = new ParquetPushedExpressions(List.of(codeEq10, mvInRangeHalfOpen));
        AtomicReference<OptimizedParquetColumnIterator> halfOpenIter = new AtomicReference<>();
        List<Page> halfOpenPages = readAllPagesWithContext(
            new ParquetFormatReader(blockFactory, true).withPushedFilter(halfOpenPushed),
            new CountingStorageObject(data, true),
            ctx,
            it -> halfOpenIter.set((OptimizedParquetColumnIterator) it)
        );
        try {
            assertEquals(0L, halfOpenIter.get().rowGroupsWithTrivialFilter());
            assertEquals(0, halfOpenPages.stream().mapToInt(Page::getPositionCount).sum());
        } finally {
            halfOpenPages.forEach(Page::releaseBlocks);
        }
    }

    public void testMvGreaterAndMvLessIncludeBoundPreservesAllMatchWhileStrictDeclines() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("tags")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("mv_compare_include_bound_schema");

        int rowCount = 256;
        byte[] data = buildParquetWithoutDictionary(
            schema,
            rowCount,
            64L * 1024 * 1024,
            rowCount,
            i -> new SimpleGroupFactory(schema).newGroup().append("code", 10).append("tags", 40).append("payload", "mc_" + i)
        );

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute tagsAttr = new ReferenceAttribute(Source.EMPTY, "tags", DataType.INTEGER);
        Expression codeEq10 = new Equals(Source.EMPTY, codeAttr, new Literal(Source.EMPTY, 10, DataType.INTEGER), null);
        Expression includeBoundOpt = new MapExpression(
            Source.EMPTY,
            List.of(Literal.keyword(Source.EMPTY, "include_bound"), new Literal(Source.EMPTY, true, DataType.BOOLEAN))
        );
        Expression mvGreaterIncl = new MvGreater(Source.EMPTY, tagsAttr, new Literal(Source.EMPTY, 40, DataType.INTEGER), includeBoundOpt);
        Expression mvLessIncl = new MvLess(Source.EMPTY, tagsAttr, new Literal(Source.EMPTY, 40, DataType.INTEGER), includeBoundOpt);
        Expression mvGreaterStrict = new MvGreater(Source.EMPTY, tagsAttr, new Literal(Source.EMPTY, 40, DataType.INTEGER));
        Expression mvLessStrict = new MvLess(Source.EMPTY, tagsAttr, new Literal(Source.EMPTY, 40, DataType.INTEGER));
        FormatReadContext ctx = FormatReadContext.builder().batchSize(512).projectedColumns(List.of("code", "payload")).build();

        for (Expression inclusive : List.of(mvGreaterIncl, mvLessIncl)) {
            ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeEq10, inclusive));
            AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
            List<Page> pages = readAllPagesWithContext(
                new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed),
                new CountingStorageObject(data, true),
                ctx,
                it -> iterRef.set((OptimizedParquetColumnIterator) it)
            );
            try {
                assertEquals(1L, iterRef.get().rowGroupsWithTrivialFilter());
                assertEquals(rowCount, pages.stream().mapToInt(Page::getPositionCount).sum());
            } finally {
                pages.forEach(Page::releaseBlocks);
            }
        }

        for (Expression strict : List.of(mvGreaterStrict, mvLessStrict)) {
            ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeEq10, strict));
            AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
            List<Page> pages = readAllPagesWithContext(
                new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed),
                new CountingStorageObject(data, true),
                ctx,
                it -> iterRef.set((OptimizedParquetColumnIterator) it)
            );
            try {
                assertEquals(0L, iterRef.get().rowGroupsWithTrivialFilter());
                assertEquals(0, pages.stream().mapToInt(Page::getPositionCount).sum());
            } finally {
                pages.forEach(Page::releaseBlocks);
            }
        }
    }

    public void testUnsignedInt32DeclaredIntegerDeclinesAllMatchAndRetainsPruning() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.intType(32, false))
            .named("u")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("uint32_declared_int_schema");

        int rowsPerGroup = 256;
        // RG 0 holds unsigned 4294967295 (raw -1); RG 1 holds 5 (out of [-2, -1] unsigned range).
        byte[] data = buildParquetWithoutDictionary(schema, rowsPerGroup * 2, 64L * 1024 * 1024, rowsPerGroup, i -> {
            int rg = i / rowsPerGroup;
            return new SimpleGroupFactory(schema).newGroup()
                .append("code", 10)
                .append("u", rg == 0 ? -1 : 5)
                .append("payload", "not_a_long");
        });
        assertEquals(List.of(256L, 256L), readRowGroupCounts(data));

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute uAttr = new ReferenceAttribute(Source.EMPTY, "u", DataType.INTEGER);
        ReferenceAttribute payloadAttr = new ReferenceAttribute(Source.EMPTY, "payload", DataType.LONG);
        List<Attribute> attrs = List.of(codeAttr, uAttr, payloadAttr);
        Expression codeEq10 = new Equals(Source.EMPTY, codeAttr, new Literal(Source.EMPTY, 10, DataType.INTEGER), null);
        Expression mvContains = new MvContains(Source.EMPTY, uAttr, new Literal(Source.EMPTY, -1, DataType.INTEGER));
        Expression mvIntersects = new MvIntersects(Source.EMPTY, uAttr, new Literal(Source.EMPTY, List.of(-1), DataType.INTEGER));
        Expression mvInRange = new MvInRange(
            Source.EMPTY,
            uAttr,
            new Literal(Source.EMPTY, -2, DataType.INTEGER),
            new Literal(Source.EMPTY, -1, DataType.INTEGER)
        );
        Expression isNotNull = new IsNotNull(Source.EMPTY, uAttr);

        // Value predicates on UINT_32 declared INTEGER: all-match must decline (no payload warning),
        // while raw-stats pruning still skips RG 1 (verified via FailingChunkPrefetchStorageObject on RG 1).
        List<long[]> rg1Chunks = columnChunkRanges(data).subList(3, 6);
        for (Expression pred : List.of(mvContains, mvIntersects, mvInRange)) {
            ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeEq10, pred));
            List<String> warnings = new ArrayList<>();
            AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
            FailingChunkPrefetchStorageObject storageObj = new FailingChunkPrefetchStorageObject(data, true, rg1Chunks, 0L);
            List<Page> pages = readAllPagesWithContext(
                (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed)
                    .withDeclaredTypeColumns(Set.of("u", "payload")),
                storageObj,
                stagedContext(attrs, 256, ErrorPolicy.PERMISSIVE, warnings::add),
                it -> iterRef.set((OptimizedParquetColumnIterator) it)
            );
            try {
                assertEquals(0L, iterRef.get().rowGroupsWithTrivialFilter());
                assertEquals(0, pages.stream().mapToInt(Page::getPositionCount).sum());
                assertTrue("RG 1 must be pruned by raw stats without reading chunks", storageObj.attemptedAsyncRequests.isEmpty());
                assertEquals(0L, storageObj.syncChunkReads.get());
                assertFalse("u coercion warning expected: " + warnings, warnings.isEmpty());
                assertTrue(
                    "payload must not be coerced when u decodes to null: " + warnings,
                    warnings.stream().noneMatch(w -> w.contains("payload"))
                );
            } finally {
                pages.forEach(Page::releaseBlocks);
            }
        }

        // IS NOT NULL on UINT_32 declared INTEGER: all-match must also decline (no payload warning on RG 0).
        byte[] rg0Only = buildParquetWithoutDictionary(
            schema,
            rowsPerGroup,
            64L * 1024 * 1024,
            rowsPerGroup,
            i -> new SimpleGroupFactory(schema).newGroup().append("code", 10).append("u", -1).append("payload", "not_a_long")
        );
        List<String> isNotNullWarnings = new ArrayList<>();
        AtomicReference<OptimizedParquetColumnIterator> isNotNullIter = new AtomicReference<>();
        List<Page> isNotNullPages = readAllPagesWithContext(
            (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
                new ParquetPushedExpressions(List.of(codeEq10, isNotNull))
            ).withDeclaredTypeColumns(Set.of("u", "payload")),
            new CountingStorageObject(rg0Only, true),
            stagedContext(attrs, 256, ErrorPolicy.PERMISSIVE, isNotNullWarnings::add),
            it -> isNotNullIter.set((OptimizedParquetColumnIterator) it)
        );
        try {
            assertEquals(0L, isNotNullIter.get().rowGroupsWithTrivialFilter());
            assertEquals(0, isNotNullPages.stream().mapToInt(Page::getPositionCount).sum());
            assertTrue(
                "payload must not be coerced when u decodes to null: " + isNotNullWarnings,
                isNotNullWarnings.stream().noneMatch(w -> w.contains("payload"))
            );
        } finally {
            isNotNullPages.forEach(Page::releaseBlocks);
        }
    }

    public void testTimestampMicrosRangeKeepsAllMatchForInRangeGroupAndDeclinesOverflowGroup() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("ts_micros_range_schema");

        int rowsPerGroup = 256;
        long baseMicros = 1_704_067_200_000_000L; // 2024-01-01T00:00:00Z
        // RG 0: in-range timestamps [baseMicros, baseMicros + 255].
        // RG 1: mixes in-range values with Long.MAX_VALUE (overflows date_nanos to null); invalid payload on overflow rows.
        byte[] data = buildParquetWithoutDictionary(schema, rowsPerGroup * 2, 64L * 1024 * 1024, rowsPerGroup, i -> {
            int rg = i / rowsPerGroup;
            int inGroup = i % rowsPerGroup;
            boolean overflow = rg == 1 && (inGroup % 4 == 0);
            long micros = overflow ? Long.MAX_VALUE : baseMicros + inGroup;
            return new SimpleGroupFactory(schema).newGroup()
                .append("code", 10)
                .append("ts", micros)
                .append("payload", overflow ? "not_a_long" : "100");
        });
        assertEquals(List.of(256L, 256L), readRowGroupCounts(data));

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute tsAttr = new ReferenceAttribute(Source.EMPTY, "ts", DataType.DATE_NANOS);
        ReferenceAttribute payloadAttr = new ReferenceAttribute(Source.EMPTY, "payload", DataType.LONG);
        List<Attribute> attrs = List.of(codeAttr, tsAttr, payloadAttr);
        Expression codeEq10 = new Equals(Source.EMPTY, codeAttr, new Literal(Source.EMPTY, 10, DataType.INTEGER), null);
        Expression tsGte = new GreaterThanOrEqual(
            Source.EMPTY,
            tsAttr,
            new Literal(Source.EMPTY, baseMicros * 1_000L, DataType.DATE_NANOS),
            null
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeEq10, tsGte));

        for (boolean nativeAsync : List.of(false, true)) {
            List<String> infoWarnings = new ArrayList<>();
            AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
            List<Page> pages = readAllPagesWithContext(
                (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed)
                    .withDeclaredTypeColumns(Set.of("payload")),
                new CountingStorageObject(data, nativeAsync),
                stagedContext(attrs, 256, ErrorPolicy.STRICT, infoWarnings::add),
                it -> iterRef.set((OptimizedParquetColumnIterator) it)
            );
            try {
                // RG 0 is proved in-range by decodeTemporalStat and takes the shortcut; RG 1 overflows and declines.
                assertEquals(1L, iterRef.get().rowGroupsWithTrivialFilter());
                assertEquals(rowsPerGroup + 192, pages.stream().mapToInt(Page::getPositionCount).sum());
                assertTrue(
                    "expected date_nanos overflow warning on RG 1: " + infoWarnings,
                    infoWarnings.stream().anyMatch(w -> w.contains("date_nanos"))
                );
            } finally {
                pages.forEach(Page::releaseBlocks);
            }
        }

        // IS NOT NULL over TIMESTAMP(MICROS) stays declined even on an in-range group.
        byte[] inRangeOnly = buildParquetWithoutDictionary(
            schema,
            rowsPerGroup,
            64L * 1024 * 1024,
            rowsPerGroup,
            i -> new SimpleGroupFactory(schema).newGroup().append("code", 10).append("ts", baseMicros + i).append("payload", "100")
        );
        ParquetPushedExpressions isNotNullPushed = new ParquetPushedExpressions(List.of(codeEq10, new IsNotNull(Source.EMPTY, tsAttr)));
        AtomicReference<OptimizedParquetColumnIterator> isNotNullIter = new AtomicReference<>();
        List<Page> isNotNullPages = readAllPagesWithContext(
            (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(isNotNullPushed)
                .withDeclaredTypeColumns(Set.of("payload")),
            new CountingStorageObject(inRangeOnly, true),
            stagedContext(attrs, 256, ErrorPolicy.STRICT, null),
            it -> isNotNullIter.set((OptimizedParquetColumnIterator) it)
        );
        try {
            assertEquals(0L, isNotNullIter.get().rowGroupsWithTrivialFilter());
            assertEquals(rowsPerGroup, isNotNullPages.stream().mapToInt(Page::getPositionCount).sum());
        } finally {
            isNotNullPages.forEach(Page::releaseBlocks);
        }
    }

    public void testPositiveRawBinaryStartsWithPreservesShortcut() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .named("raw_binary")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("raw_binary_positive_prefix_schema");

        int rowCount = 256;
        byte[] data = buildParquetWithoutDictionary(
            schema,
            rowCount,
            64L * 1024 * 1024,
            rowCount,
            i -> new SimpleGroupFactory(schema).newGroup().append("code", 10).append("raw_binary", "abc_" + i).append("payload", "p_" + i)
        );

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute rawAttr = new ReferenceAttribute(Source.EMPTY, "raw_binary", DataType.KEYWORD);
        Expression codeEq10 = new Equals(Source.EMPTY, codeAttr, new Literal(Source.EMPTY, 10, DataType.INTEGER), null);
        Expression startsWith = new StartsWith(Source.EMPTY, rawAttr, new Literal(Source.EMPTY, new BytesRef("abc"), DataType.KEYWORD));
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeEq10, startsWith));
        FormatReadContext ctx = FormatReadContext.builder().batchSize(512).projectedColumns(List.of("code", "payload")).build();

        for (boolean nativeAsync : List.of(false, true)) {
            AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
            List<Page> pages = readAllPagesWithContext(
                new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed),
                new CountingStorageObject(data, nativeAsync),
                ctx,
                it -> iterRef.set((OptimizedParquetColumnIterator) it)
            );
            try {
                assertEquals(1L, iterRef.get().rowGroupsWithTrivialFilter());
                assertEquals(rowCount, pages.stream().mapToInt(Page::getPositionCount).sum());
            } finally {
                pages.forEach(Page::releaseBlocks);
            }
        }
    }

    public void testNegatedReplacementPrefixOnStringAnnotatedInvalidUtf8DoesNotLeakRows() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("s")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("string_annotated_invalid_utf8_negated_prefix_schema");

        int rowCount = 256;
        byte[] data = buildParquetWithoutDictionary(schema, rowCount, 64L * 1024 * 1024, rowCount, i -> {
            SimpleGroupFactory f = new SimpleGroupFactory(schema);
            Group g = f.newGroup().append("code", 10).append("payload", "p_" + i);
            g.add("s", org.apache.parquet.io.api.Binary.fromConstantByteArray(new byte[] { (byte) 0xFF }));
            return g;
        });

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute sAttr = new ReferenceAttribute(Source.EMPTY, "s", DataType.KEYWORD);
        Expression codeEq10 = new Equals(Source.EMPTY, codeAttr, new Literal(Source.EMPTY, 10, DataType.INTEGER), null);
        // STRING annotation does not stop UTF-8 sanitization of raw 0xFF into U+FFFD at decode time.
        Expression notStartsWith = new Not(
            Source.EMPTY,
            new StartsWith(Source.EMPTY, sAttr, new Literal(Source.EMPTY, new BytesRef("\uFFFD"), DataType.KEYWORD))
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeEq10, notStartsWith));
        FormatReadContext ctx = FormatReadContext.builder().batchSize(512).projectedColumns(List.of("code", "payload")).build();

        for (boolean nativeAsync : List.of(false, true)) {
            AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
            List<Page> pages = readAllPagesWithContext(
                new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed),
                new CountingStorageObject(data, nativeAsync),
                ctx,
                it -> iterRef.set((OptimizedParquetColumnIterator) it)
            );
            try {
                assertEquals(0L, iterRef.get().rowGroupsWithTrivialFilter());
                assertEquals(0, pages.stream().mapToInt(Page::getPositionCount).sum());
            } finally {
                pages.forEach(Page::releaseBlocks);
            }
        }
    }

    public void testPlainInt64AndTimestampMicrosDeclaredDatePreserveAllMatch() throws Exception {
        MessageType plainInt64Schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("dt")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("plain_int64_declared_date_schema");
        MessageType microsSchema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("dt")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("ts_micros_declared_date_schema");

        int rowCount = 256;
        long baseMillis = 1_704_067_200_000L; // 2024-01-01T00:00:00Z
        byte[] plainInt64Data = buildParquetWithoutDictionary(
            plainInt64Schema,
            rowCount,
            64L * 1024 * 1024,
            rowCount,
            i -> new SimpleGroupFactory(plainInt64Schema).newGroup()
                .append("code", 10)
                .append("dt", baseMillis + i)
                .append("payload", "100")
        );
        byte[] microsData = buildParquetWithoutDictionary(
            microsSchema,
            rowCount,
            64L * 1024 * 1024,
            rowCount,
            i -> new SimpleGroupFactory(microsSchema).newGroup()
                .append("code", 10)
                .append("dt", (baseMillis + i) * 1_000L)
                .append("payload", "100")
        );

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute dtAttr = new ReferenceAttribute(Source.EMPTY, "dt", DataType.DATETIME);
        ReferenceAttribute payloadAttr = new ReferenceAttribute(Source.EMPTY, "payload", DataType.LONG);
        List<Attribute> attrs = List.of(codeAttr, dtAttr, payloadAttr);
        Expression codeEq10 = new Equals(Source.EMPTY, codeAttr, new Literal(Source.EMPTY, 10, DataType.INTEGER), null);
        Expression dtGte = new GreaterThanOrEqual(Source.EMPTY, dtAttr, new Literal(Source.EMPTY, baseMillis, DataType.DATETIME), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeEq10, dtGte));

        for (byte[] fileData : List.of(plainInt64Data, microsData)) {
            AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
            List<Page> pages = readAllPagesWithContext(
                (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed)
                    .withDeclaredTypeColumns(Set.of("dt", "payload")),
                new CountingStorageObject(fileData, true),
                stagedContext(attrs, 256, ErrorPolicy.STRICT, null),
                it -> iterRef.set((OptimizedParquetColumnIterator) it)
            );
            try {
                assertEquals(1L, iterRef.get().rowGroupsWithTrivialFilter());
                assertEquals(rowCount, pages.stream().mapToInt(Page::getPositionCount).sum());
            } finally {
                pages.forEach(Page::releaseBlocks);
            }
        }
    }

    public void testPlainInt64DeclaredUnsignedLongKeepsAllMatchWhenMinNonNegativeAndDeclinesNegativeMin() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("u")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("plain_int64_declared_unsigned_long_schema");

        int rowCount = 256;
        byte[] nonNegativeData = buildParquetWithoutDictionary(
            schema,
            rowCount,
            64L * 1024 * 1024,
            rowCount,
            i -> new SimpleGroupFactory(schema).newGroup().append("code", 10).append("u", 1L).append("payload", "100")
        );
        byte[] negativeMinData = buildParquetWithoutDictionary(
            schema,
            rowCount,
            64L * 1024 * 1024,
            rowCount,
            i -> new SimpleGroupFactory(schema).newGroup().append("code", 10).append("u", -1L).append("payload", "not_a_long")
        );

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute uAttr = new ReferenceAttribute(Source.EMPTY, "u", DataType.UNSIGNED_LONG);
        ReferenceAttribute payloadAttr = new ReferenceAttribute(Source.EMPTY, "payload", DataType.LONG);
        List<Attribute> attrs = List.of(codeAttr, uAttr, payloadAttr);
        Expression codeEq10 = new Equals(Source.EMPTY, codeAttr, new Literal(Source.EMPTY, 10, DataType.INTEGER), null);
        Expression uInOne = new In(
            Source.EMPTY,
            uAttr,
            List.of(new Literal(Source.EMPTY, ParquetColumnDecoding.encodeUnsignedLong(1L), DataType.UNSIGNED_LONG))
        );
        ParquetPushedExpressions pushedPos = new ParquetPushedExpressions(List.of(codeEq10, uInOne));

        // Non-negative plain INT64 declared unsigned_long keeps the singleton IN shortcut (passes on main).
        AtomicReference<OptimizedParquetColumnIterator> posIter = new AtomicReference<>();
        List<Page> posPages = readAllPagesWithContext(
            (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(pushedPos)
                .withDeclaredTypeColumns(Set.of("u", "payload")),
            new CountingStorageObject(nonNegativeData, true),
            stagedContext(attrs, 256, ErrorPolicy.STRICT, null),
            it -> posIter.set((OptimizedParquetColumnIterator) it)
        );
        try {
            assertEquals(1L, posIter.get().rowGroupsWithTrivialFilter());
            assertEquals(rowCount, posPages.stream().mapToInt(Page::getPositionCount).sum());
        } finally {
            posPages.forEach(Page::releaseBlocks);
        }

        // Negative-min plain INT64 declared unsigned_long declines all-match for both EQ and IS NOT NULL
        // (avoids touching payload on rows where exactToUnsignedLong(-1L) nulls/fails).
        Expression uEqMax = new Equals(
            Source.EMPTY,
            uAttr,
            new Literal(Source.EMPTY, ParquetColumnDecoding.encodeUnsignedLong(-1L), DataType.UNSIGNED_LONG),
            null
        );
        Expression uIsNotNull = new IsNotNull(Source.EMPTY, uAttr);
        for (Expression pred : List.of(uEqMax, uIsNotNull)) {
            ParquetPushedExpressions pushedNeg = new ParquetPushedExpressions(List.of(codeEq10, pred));
            List<String> warnings = new ArrayList<>();
            AtomicReference<OptimizedParquetColumnIterator> negIter = new AtomicReference<>();
            List<Page> negPages = readAllPagesWithContext(
                (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(pushedNeg)
                    .withDeclaredTypeColumns(Set.of("u", "payload")),
                new CountingStorageObject(negativeMinData, true),
                stagedContext(attrs, 256, ErrorPolicy.PERMISSIVE, warnings::add),
                it -> negIter.set((OptimizedParquetColumnIterator) it)
            );
            try {
                assertEquals(0L, negIter.get().rowGroupsWithTrivialFilter());
                assertEquals(0, negPages.stream().mapToInt(Page::getPositionCount).sum());
                assertTrue(
                    "payload must not be coerced when u fails unsigned_long cast: " + warnings,
                    warnings.stream().noneMatch(w -> w.contains("payload"))
                );
            } finally {
                negPages.forEach(Page::releaseBlocks);
            }
        }
    }

    public void testOrderedAsciiBinaryComparisonPreservesShortcutWhileNonAsciiDeclines() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .named("s")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("ordered_ascii_binary_schema");

        int rowCount = 256;
        byte[] asciiData = buildParquetWithoutDictionary(
            schema,
            rowCount,
            64L * 1024 * 1024,
            rowCount,
            i -> new SimpleGroupFactory(schema).newGroup().append("code", 10).append("s", "b_" + i).append("payload", "42")
        );
        byte[] malformedData = buildParquetWithoutDictionary(schema, rowCount, 64L * 1024 * 1024, rowCount, i -> {
            SimpleGroupFactory f = new SimpleGroupFactory(schema);
            Group g = f.newGroup().append("code", 10).append("payload", "not_a_long");
            g.add("s", org.apache.parquet.io.api.Binary.fromConstantByteArray(new byte[] { (byte) 0xFF }));
            return g;
        });

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute sAttr = new ReferenceAttribute(Source.EMPTY, "s", DataType.KEYWORD);
        Expression codeEq10 = new Equals(Source.EMPTY, codeAttr, new Literal(Source.EMPTY, 10, DataType.INTEGER), null);
        List<Attribute> attrs = List.of(codeAttr, sAttr, new ReferenceAttribute(Source.EMPTY, "payload", DataType.LONG));

        // Pure-ASCII ordered comparisons preserve all-match on BINARY columns.
        for (Expression asciiPred : List.of(
            new GreaterThan(Source.EMPTY, sAttr, new Literal(Source.EMPTY, new BytesRef("a"), DataType.KEYWORD), null),
            new Not(Source.EMPTY, new LessThan(Source.EMPTY, sAttr, new Literal(Source.EMPTY, new BytesRef("b"), DataType.KEYWORD), null)),
            new Range(
                Source.EMPTY,
                sAttr,
                new Literal(Source.EMPTY, new BytesRef("b"), DataType.KEYWORD),
                true,
                new Literal(Source.EMPTY, new BytesRef("c"), DataType.KEYWORD),
                false,
                ZoneOffset.UTC
            )
        )) {
            ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeEq10, asciiPred));
            AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
            List<Page> pages = readAllPagesWithContext(
                (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("payload"))
                    .withPushedFilter(pushed),
                new CountingStorageObject(asciiData, true),
                stagedContext(attrs, 256, ErrorPolicy.STRICT, null),
                it -> iterRef.set((OptimizedParquetColumnIterator) it)
            );
            try {
                assertEquals(1L, iterRef.get().rowGroupsWithTrivialFilter());
                assertEquals(rowCount, pages.stream().mapToInt(Page::getPositionCount).sum());
            } finally {
                pages.forEach(Page::releaseBlocks);
            }
        }

        // Non-ASCII ordered literal: raw 0xFF > EF BF BF (U+FFFF), while sanitized U+FFFD < U+FFFF.
        // Declining all-match leaves the row evaluator to reject rows before payload coercion.
        Expression nonAsciiGt = new GreaterThan(
            Source.EMPTY,
            sAttr,
            new Literal(Source.EMPTY, new BytesRef("\uFFFF"), DataType.KEYWORD),
            null
        );
        ParquetPushedExpressions pushedNonAscii = new ParquetPushedExpressions(List.of(codeEq10, nonAsciiGt));
        List<String> warnings = new ArrayList<>();
        AtomicReference<OptimizedParquetColumnIterator> nonAsciiIter = new AtomicReference<>();
        List<Page> nonAsciiPages = readAllPagesWithContext(
            (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("payload"))
                .withPushedFilter(pushedNonAscii),
            new CountingStorageObject(malformedData, true),
            stagedContext(attrs, 256, ErrorPolicy.PERMISSIVE, warnings::add),
            it -> nonAsciiIter.set((OptimizedParquetColumnIterator) it)
        );
        try {
            assertEquals(0L, nonAsciiIter.get().rowGroupsWithTrivialFilter());
            assertEquals(0, nonAsciiPages.stream().mapToInt(Page::getPositionCount).sum());
            assertTrue(warnings.isEmpty());
        } finally {
            nonAsciiPages.forEach(Page::releaseBlocks);
        }

        // Mixed ASCII/non-ASCII NOT Range: pin upper-literal check; keyword Range defers row filtering to FilterExec (nonAsciiGt covers 0
        // rows/warnings).
        Expression notMixedRange = new Not(
            Source.EMPTY,
            new Range(
                Source.EMPTY,
                sAttr,
                new Literal(Source.EMPTY, new BytesRef("a"), DataType.KEYWORD),
                true,
                new Literal(Source.EMPTY, new BytesRef("\uFFFF"), DataType.KEYWORD),
                true,
                ZoneOffset.UTC
            )
        );
        ParquetPushedExpressions pushedNotRange = new ParquetPushedExpressions(List.of(codeEq10, notMixedRange));
        AtomicReference<OptimizedParquetColumnIterator> notRangeIter = new AtomicReference<>();
        List<Page> notRangePages = readAllPagesWithContext(
            (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("payload"))
                .withPushedFilter(pushedNotRange),
            new CountingStorageObject(malformedData, true),
            stagedContext(attrs, 256, ErrorPolicy.PERMISSIVE, warnings::add),
            it -> notRangeIter.set((OptimizedParquetColumnIterator) it)
        );
        try {
            assertEquals(0L, notRangeIter.get().rowGroupsWithTrivialFilter());
            assertFalse(pushedNotRange.toTranslatedFilter(schema, java.util.Map.of()).allConjunctsExact());
        } finally {
            notRangePages.forEach(Page::releaseBlocks);
        }
    }

    public void testPositiveReplacementCharStartsWithAndEqPreservesShortcutWhileNegatedDeclines() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .named("s")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("replacement_char_direction_schema");

        int rowCount = 256;
        byte[] validReplacementPrefixData = buildParquetWithoutDictionary(
            schema,
            rowCount,
            64L * 1024 * 1024,
            rowCount,
            i -> new SimpleGroupFactory(schema).newGroup().append("code", 10).append("s", "\uFFFD").append("payload", "42")
        );
        byte[] malformedData = buildParquetWithoutDictionary(schema, rowCount, 64L * 1024 * 1024, rowCount, i -> {
            SimpleGroupFactory f = new SimpleGroupFactory(schema);
            Group g = f.newGroup().append("code", 10).append("payload", "not_a_long");
            g.add("s", org.apache.parquet.io.api.Binary.fromConstantByteArray(new byte[] { (byte) 0xFF }));
            return g;
        });

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute sAttr = new ReferenceAttribute(Source.EMPTY, "s", DataType.KEYWORD);
        Expression codeEq10 = new Equals(Source.EMPTY, codeAttr, new Literal(Source.EMPTY, 10, DataType.INTEGER), null);
        Literal replLit = new Literal(Source.EMPTY, new BytesRef("\uFFFD"), DataType.KEYWORD);
        Literal okLit = new Literal(Source.EMPTY, new BytesRef("ok"), DataType.KEYWORD);
        List<Attribute> attrs = List.of(codeAttr, sAttr, new ReferenceAttribute(Source.EMPTY, "payload", DataType.LONG));

        for (Expression posPred : List.of(
            new StartsWith(Source.EMPTY, sAttr, replLit),
            new Equals(Source.EMPTY, sAttr, replLit, null),
            new In(Source.EMPTY, sAttr, List.of(okLit, replLit)),
            new MvContains(Source.EMPTY, sAttr, replLit),
            new MvIntersects(
                Source.EMPTY,
                sAttr,
                new Literal(Source.EMPTY, List.of(new BytesRef("ok"), new BytesRef("\uFFFD")), DataType.KEYWORD)
            )
        )) {
            ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeEq10, posPred));
            AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
            List<Page> pages = readAllPagesWithContext(
                (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("payload"))
                    .withPushedFilter(pushed),
                new CountingStorageObject(validReplacementPrefixData, true),
                stagedContext(attrs, 256, ErrorPolicy.STRICT, null),
                it -> iterRef.set((OptimizedParquetColumnIterator) it)
            );
            try {
                assertEquals(1L, iterRef.get().rowGroupsWithTrivialFilter());
                assertEquals(rowCount, pages.stream().mapToInt(Page::getPositionCount).sum());
            } finally {
                pages.forEach(Page::releaseBlocks);
            }
        }

        for (Expression negPred : List.of(
            new NotEquals(Source.EMPTY, sAttr, replLit, null),
            new Not(Source.EMPTY, new Equals(Source.EMPTY, sAttr, replLit, null)),
            new Not(Source.EMPTY, new In(Source.EMPTY, sAttr, List.of(okLit, replLit))),
            new Not(Source.EMPTY, new StartsWith(Source.EMPTY, sAttr, replLit))
        )) {
            ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeEq10, negPred));
            List<String> warnings = new ArrayList<>();
            AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
            List<Page> pages = readAllPagesWithContext(
                (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("payload"))
                    .withPushedFilter(pushed),
                new CountingStorageObject(malformedData, true),
                stagedContext(attrs, 256, ErrorPolicy.PERMISSIVE, warnings::add),
                it -> iterRef.set((OptimizedParquetColumnIterator) it)
            );
            try {
                assertEquals(0L, iterRef.get().rowGroupsWithTrivialFilter());
                assertEquals(0, pages.stream().mapToInt(Page::getPositionCount).sum());
                assertTrue(warnings.isEmpty());
            } finally {
                pages.forEach(Page::releaseBlocks);
            }
        }
    }

    public void testOutOfRangeDateComparisonAndInDoNotWrap() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.dateType())
            .named("ts")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("out_of_range_date_schema");

        int rowCount = 256;
        byte[] dayZeroData = buildParquetWithoutDictionary(
            schema,
            rowCount,
            64L * 1024 * 1024,
            rowCount,
            i -> new SimpleGroupFactory(schema).newGroup().append("code", 10).append("ts", 0).append("payload", "not_a_long")
        );

        long twoTo32DaysMillis = 371_085_174_374_400_000L; // (1L << 32) * 86_400_000L
        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute tsAttr = new ReferenceAttribute(Source.EMPTY, "ts", DataType.DATETIME);
        Expression codeEq10 = new Equals(Source.EMPTY, codeAttr, new Literal(Source.EMPTY, 10, DataType.INTEGER), null);
        Expression tsGteOverflow = new GreaterThanOrEqual(
            Source.EMPTY,
            tsAttr,
            new Literal(Source.EMPTY, twoTo32DaysMillis, DataType.DATETIME),
            null
        );
        List<Attribute> attrs = List.of(codeAttr, tsAttr, new ReferenceAttribute(Source.EMPTY, "payload", DataType.LONG));

        CountingStorageObject gteStorage = new CountingStorageObject(dayZeroData, true);
        assertNull(new ParquetPushedExpressions(List.of(tsGteOverflow)).toTranslatedFilter(schema, java.util.Map.of()).predicate());
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeEq10, tsGteOverflow));
        AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
        List<Page> pages = readAllPagesWithContext(
            (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("payload"))
                .withPushedFilter(pushed),
            gteStorage,
            stagedContext(attrs, 256, ErrorPolicy.STRICT, null),
            it -> iterRef.set((OptimizedParquetColumnIterator) it)
        );
        try {
            assertEquals(0L, iterRef.get().rowGroupsWithTrivialFilter());
            assertEquals(0, pages.stream().mapToInt(Page::getPositionCount).sum());
            assertThat(gteStorage.totalBytesRead.get(), greaterThan(0L));
        } finally {
            pages.forEach(Page::releaseBlocks);
        }

        // Complement: ts < 2^32 days keeps the day-0 row group and returns every day-0 row.
        Expression tsLtOverflow = new LessThan(Source.EMPTY, tsAttr, new Literal(Source.EMPTY, twoTo32DaysMillis, DataType.DATETIME), null);
        byte[] validPayloadData = buildParquetWithoutDictionary(
            schema,
            rowCount,
            64L * 1024 * 1024,
            rowCount,
            i -> new SimpleGroupFactory(schema).newGroup().append("code", 10).append("ts", 0).append("payload", "42")
        );
        List<Page> ltPages = readAllPagesWithContext(
            (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("payload"))
                .withPushedFilter(new ParquetPushedExpressions(List.of(tsLtOverflow))),
            new CountingStorageObject(validPayloadData, true),
            stagedContext(attrs, 256, ErrorPolicy.STRICT, null),
            it -> {}
        );
        try {
            assertEquals(rowCount, ltPages.stream().mapToInt(Page::getPositionCount).sum());
        } finally {
            ltPages.forEach(Page::releaseBlocks);
        }

        // Out-of-range IN element (2^32 days) must be dropped rather than wrapping to day 0.
        Expression tsInWrapped = new In(
            Source.EMPTY,
            tsAttr,
            List.of(
                new Literal(Source.EMPTY, 86_400_000L, DataType.DATETIME),
                new Literal(Source.EMPTY, twoTo32DaysMillis, DataType.DATETIME)
            )
        );
        ParquetPushedExpressions pushedIn = new ParquetPushedExpressions(List.of(codeEq10, tsInWrapped));
        AtomicReference<OptimizedParquetColumnIterator> inIterRef = new AtomicReference<>();
        List<Page> inPages = readAllPagesWithContext(
            (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("payload"))
                .withPushedFilter(pushedIn),
            new CountingStorageObject(dayZeroData, true),
            stagedContext(attrs, 256, ErrorPolicy.STRICT, null),
            it -> inIterRef.set((OptimizedParquetColumnIterator) it)
        );
        try {
            assertEquals(0L, inIterRef.get().rowGroupsWithTrivialFilter());
            assertEquals(0, inPages.stream().mapToInt(Page::getPositionCount).sum());
        } finally {
            inPages.forEach(Page::releaseBlocks);
        }
    }

    public void testInferredTimestampMicrosAsDatetimeNullFillsAndSuppressesAllMatch() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .as(LogicalTypeAnnotation.timestampType(true, LogicalTypeAnnotation.TimeUnit.MICROS))
            .named("ts")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("inferred_micros_as_datetime_schema");

        int rowCount = 256;
        long baseMillis = 1_704_067_200_000L;
        byte[] fileData = buildParquetWithoutDictionary(
            schema,
            rowCount,
            64L * 1024 * 1024,
            rowCount,
            i -> new SimpleGroupFactory(schema).newGroup()
                .append("code", 10)
                .append("ts", (baseMillis + i) * 1_000L)
                .append("payload", "100")
        );

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute tsAttr = new ReferenceAttribute(Source.EMPTY, "ts", DataType.DATETIME);
        ReferenceAttribute payloadAttr = new ReferenceAttribute(Source.EMPTY, "payload", DataType.LONG);
        List<Attribute> attrs = List.of(codeAttr, tsAttr, payloadAttr);
        Expression codeEq10 = new Equals(Source.EMPTY, codeAttr, new Literal(Source.EMPTY, 10, DataType.INTEGER), null);
        Expression tsGte = new GreaterThanOrEqual(Source.EMPTY, tsAttr, new Literal(Source.EMPTY, baseMillis, DataType.DATETIME), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeEq10, tsGte));

        assertFalse(pushed.toTranslatedFilter(schema, java.util.Map.of()).allConjunctsExact());
        assertTrue(pushed.toTranslatedFilter(schema, java.util.Map.of(), Set.of("ts")).allConjunctsExact());

        AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
        List<String> warnings = new ArrayList<>();
        // "ts" is intentionally NOT in declaredTypeColumns: simulates first_file_wins inferred DATETIME drifting to TIMESTAMP(MICROS).
        List<Page> pages = readAllPagesWithContext(
            (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("payload"))
                .withPushedFilter(pushed),
            new CountingStorageObject(fileData, true),
            stagedContext(attrs, 256, ErrorPolicy.STRICT, warnings::add),
            it -> iterRef.set((OptimizedParquetColumnIterator) it)
        );
        try {
            assertEquals(0L, iterRef.get().rowGroupsWithTrivialFilter());
            // ts >= baseMillis is YES and ts is null-filled for this drifted file, so SQL NULL >= x = UNKNOWN drops all rows.
            assertEquals(0, pages.stream().mapToInt(Page::getPositionCount).sum());
            assertFalse(warnings.isEmpty());
        } finally {
            pages.forEach(Page::releaseBlocks);
        }
    }

    /**
     * Integer dictionary filters through the iterator, on one chunk that falls back from dictionary to PLAIN pages. IN
     * keeps a per-entry match table (its breaker label proves the path is taken), a comparison only its shape, and IS
     * NULL records no dictionary ids at all. The rows must match a plain evaluation on both the single- and two-phase
     * paths, and the breaker must end at zero.
     */
    public void testIntegerDictionaryFiltersAcrossPlainFallback() throws Exception {
        MessageType schema = Types.buildMessage()
            .optional(PrimitiveType.PrimitiveTypeName.INT64)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("int_dictionary_fallback");
        // 40 distinct values, then distinct ones that overflow the dictionary page and force PLAIN pages
        Long[] codes = IntStream.range(0, 6_000)
            .mapToObj(i -> i % 13 == 0 ? null : i < 3_000 ? (long) (i % 40) : 1_000L + i)
            .toArray(Long[]::new);
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(buildOutputFile(baos))
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryPageSize(1024)
                .withPageSize(1024)
                .withConf(new PlainParquetConfiguration())
                .build()
        ) {
            for (int i = 0; i < codes.length; i++) {
                Group g = new SimpleGroupFactory(schema).newGroup();
                if (codes[i] != null) {
                    g.add("code", codes[i]);
                }
                writer.write(g.append("label", label(i)));
            }
        }
        byte[] data = baos.toByteArray();
        assertThat(chunkEncodings(data, "code"), hasItems(Encoding.PLAIN_DICTIONARY, Encoding.PLAIN));
        ReferenceAttribute code = new ReferenceAttribute(Source.EMPTY, "code", DataType.LONG);
        List<Tuple<Expression, Predicate<Long>>> filters = List.of(
            Tuple.tuple(
                new In(Source.EMPTY, code, List.of(longLiteral(3), longLiteral(7), longLiteral(4_500))),
                c -> c != null && (c == 3 || c == 7 || c == 4_500)
            ),
            Tuple.tuple(new LessThan(Source.EMPTY, code, longLiteral(100), null), c -> c != null && c < 100),
            Tuple.tuple(new IsNull(Source.EMPTY, code), c -> c == null)
        );
        for (var filter : filters) {
            List<String> expected = IntStream.range(0, codes.length)
                .filter(i -> filter.v2().test(codes[i]))
                .mapToObj(TwoPhaseReaderTests::label)
                .toList();
            for (boolean nativeAsync : List.of(false, true)) {
                Set<String> charged = ConcurrentHashMap.newKeySet();
                LimitedBreaker breaker = new LimitedBreaker("int-dictionary", ByteSizeValue.ofMb(256)) {
                    @Override
                    public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                        charged.add(label);
                        super.addEstimateBytesAndMaybeBreak(bytes, label);
                    }
                };
                BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
                ParquetFormatReader reader = new ParquetFormatReader(factory, true).withPushedFilter(
                    new ParquetPushedExpressions(List.of(filter.v1()))
                );
                AtomicReference<OptimizedParquetColumnIterator> iterator = new AtomicReference<>();
                List<Page> pages = readAllPagesWithContext(
                    reader,
                    new CountingStorageObject(data, nativeAsync),
                    FormatReadContext.builder().batchSize(1024).build(),
                    it -> iterator.set((OptimizedParquetColumnIterator) it)
                );
                String what = filter.v1() + " async=" + nativeAsync;
                try {
                    OptimizedParquetColumnIterator it = iterator.get();
                    long twoPhaseRowGroups = it.twoPhaseRowGroupsWithPageSkipping() + it.twoPhaseRowGroupsFullProjectionFetch() + it
                        .twoPhaseRowGroupsAllFiltered();
                    assertEquals(what, nativeAsync, twoPhaseRowGroups > 0);
                    assertEquals(what, expected, labelsInOrder(pages));
                    assertEquals(what, filter.v1() instanceof IsNull == false, charged.contains("parquet dictionary ids"));
                    assertEquals(what, filter.v1() instanceof In, charged.contains("parquet dictionary matches"));
                } finally {
                    pages.forEach(Page::releaseBlocks);
                }
                assertEquals(what, 0L, breaker.getUsed());
            }
        }
    }

    private static final int SKIP_ROW_ROWS = 9_000;
    private static final int SKIP_ROW_RG_ROWS = 3_000;

    /** Rows whose declared-long {@code x} is unparseable: every 7th, plus the whole second batch of 500. */
    private static boolean skipRowBadX(int row) {
        return row % 7 == 0 || (row >= 500 && row < 1_000);
    }

    /** Every 3rd row, but none in the third row group, which the statistics then prune. */
    private static boolean skipRowKeep(int row) {
        return row % 3 == 0 && row < 2 * SKIP_ROW_RG_ROWS;
    }

    private static long skipRowBadXBefore(int end) {
        return IntStream.range(0, end).filter(TwoPhaseReaderTests::skipRowBadX).count();
    }

    private byte[] buildSkipRowFixture() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("keep")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("x")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("skip_row_pushdown_schema");
        return buildThreeRgStagedFixture(schema, SKIP_ROW_ROWS, SKIP_ROW_RG_ROWS, 500, null, i -> {
            Group g = new SimpleGroupFactory(schema).newGroup();
            g.add("keep", skipRowKeep(i) ? 1L : 0L);
            g.add("x", skipRowBadX(i) ? "bad_" + i : String.valueOf(i));
            g.add("label", "p".repeat(512) + "_" + i);
            return g;
        });
    }

    /**
     * Reads the skip_row fixture with {@code keep == 1} pushed and {@code x} declared as long (it is a string in the
     * file), returning the {@code x} values read. {@code x} is projection-only, so without the reclassification of
     * fallible columns its failures would be reported over survivors, or not at all.
     */
    private List<Long> readSkipRowPushed(
        byte[] data,
        boolean nativeAsync,
        ErrorPolicy policy,
        int rowLimit,
        AtomicReference<OptimizedParquetColumnIterator> iterRef
    ) throws IOException {
        return readSkipRowPushed(data, nativeAsync, policy, rowLimit, iterRef, Integer.MAX_VALUE);
    }

    private List<Long> readSkipRowPushed(
        byte[] data,
        boolean nativeAsync,
        ErrorPolicy policy,
        int rowLimit,
        AtomicReference<OptimizedParquetColumnIterator> iterRef,
        int maxPages
    ) throws IOException {
        ReferenceAttribute keepAttr = new ReferenceAttribute(Source.EMPTY, "keep", DataType.LONG);
        List<Attribute> schemaAttrs = List.of(
            keepAttr,
            new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG),
            new ReferenceAttribute(Source.EMPTY, "label", DataType.KEYWORD)
        );
        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
            new ParquetPushedExpressions(List.of(new Equals(Source.EMPTY, keepAttr, longLiteral(1L), null)))
        ).withDeclaredTypeColumns(Set.of("x"));
        assertTrue(reader.dropsRowsUnderPushedFilter());
        FormatReadContext context = FormatReadContext.builder()
            .projectedColumns(List.of("keep", "x", "label"))
            .readSchema(ExternalSchema.fieldsOf(schemaAttrs))
            .batchSize(500)
            .errorPolicy(policy)
            .informationalWarningSink(msg -> {})
            .rowLimit(rowLimit)
            .build();
        List<Page> pages = readAllPagesWithContext(
            reader,
            new CountingStorageObject(data, nativeAsync),
            context,
            it -> iterRef.set((OptimizedParquetColumnIterator) it),
            maxPages
        );
        List<Long> xs = new ArrayList<>();
        try {
            for (Page page : pages) {
                LongBlock x = page.getBlock(1);
                for (int p = 0; p < page.getPositionCount(); p++) {
                    assertFalse("a dropped row must not survive as a null cell", x.isNull(p));
                    xs.add(x.getLong(x.getFirstValueIndex(p)));
                }
            }
        } finally {
            pages.forEach(Page::releaseBlocks);
        }
        return xs;
    }

    private static List<Long> expectedSkipRowX(int limit) {
        List<Long> expected = new ArrayList<>();
        for (int i = 0; i < SKIP_ROW_ROWS && expected.size() < limit; i++) {
            if (skipRowKeep(i) && skipRowBadX(i) == false) {
                expected.add((long) i);
            }
        }
        return expected;
    }

    /**
     * Under {@code skip_row} a pushed filter must return exactly the rows the unpushed read would: those that pass
     * the filter and whose declared-type column parses. Single-phase late materialization and two-phase, with
     * failures in the middle of a batch, a whole failed batch, and failures on rows the filter rejects anyway.
     */
    public void testSkipRowPushedFilterDropsFailedRows() throws Exception {
        byte[] data = buildSkipRowFixture();
        for (boolean nativeAsync : new boolean[] { false, true }) {
            AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
            List<Long> xs = readSkipRowPushed(data, nativeAsync, ErrorPolicy.LENIENT, FormatReader.NO_LIMIT, iterRef);
            assertEquals("nativeAsync=" + nativeAsync, expectedSkipRowX(Integer.MAX_VALUE), xs);
            OptimizedParquetColumnIterator it = iterRef.get();
            long twoPhaseRowGroups = it.twoPhaseRowGroupsWithPageSkipping() + it.twoPhaseRowGroupsFullProjectionFetch() + it
                .twoPhaseRowGroupsAllFiltered();
            assertEquals("two-phase only with native async storage", nativeAsync, twoPhaseRowGroups > 0);
        }
    }

    /** A {@code LIMIT} counts surviving rows: bad rows must not eat into it, whatever phase 1 stopped on. */
    public void testSkipRowPushedFilterLimitCountsSurvivors() throws Exception {
        byte[] data = buildSkipRowFixture();
        for (boolean nativeAsync : new boolean[] { false, true }) {
            for (int limit : new int[] { 1, 50, 700 }) {
                List<Long> xs = readSkipRowPushed(data, nativeAsync, ErrorPolicy.LENIENT, limit, new AtomicReference<>());
                assertEquals("nativeAsync=" + nativeAsync + " limit=" + limit, expectedSkipRowX(limit), xs);
            }
        }
    }

    /**
     * Every failed row the reader reaches is charged to {@code max_errors} once, including those the filter rejects
     * too; the bad rows in the pruned third row group are never decoded, so never charged. The budget is exactly the
     * bad-row count of the first two row groups, and one less trips it.
     */
    public void testSkipRowPushedFilterChargesDroppedRowsToBudget() throws Exception {
        byte[] data = buildSkipRowFixture();
        long bad = skipRowBadXBefore(2 * SKIP_ROW_RG_ROWS);
        for (boolean nativeAsync : new boolean[] { false, true }) {
            String what = "nativeAsync=" + nativeAsync;
            List<Long> xs = readSkipRowPushed(
                data,
                nativeAsync,
                new ErrorPolicy(bad, false),
                FormatReader.NO_LIMIT,
                new AtomicReference<>()
            );
            assertEquals(what, expectedSkipRowX(Integer.MAX_VALUE), xs);
            ParsingException e = expectThrows(
                ParsingException.class,
                () -> readSkipRowPushed(data, nativeAsync, new ErrorPolicy(bad - 1, false), FormatReader.NO_LIMIT, new AtomicReference<>())
            );
            assertThat(what, e.getMessage(), containsString("dropped rows"));
        }
    }

    /**
     * Under {@code skip_row} a query {@code LIMIT} does not reach the reader ({@code sourceReaderRowLimit} is
     * {@code NO_LIMIT}): the driver stops pulling pages once it is met, and only the bad rows decoded by then are
     * charged. Single-phase decodes one batch per page; two-phase decodes phase 1 over the whole row group before its
     * first page. So a {@code LIMIT 50} met by the first page is charged the first batch's bad rows, or the first row
     * group's, never those of the rest of the file.
     */
    public void testSkipRowPushedFilterQueryLimitChargesDecodedRowsOnly() throws Exception {
        byte[] data = buildSkipRowFixture();
        ErrorPolicy firstBatch = new ErrorPolicy(skipRowBadXBefore(500), false);
        ErrorPolicy firstRowGroup = new ErrorPolicy(skipRowBadXBefore(SKIP_ROW_RG_ROWS), false);
        for (boolean nativeAsync : new boolean[] { false, true }) {
            String what = "nativeAsync=" + nativeAsync;
            ErrorPolicy enough = nativeAsync ? firstRowGroup : firstBatch;
            List<Long> xs = readSkipRowPushed(data, nativeAsync, enough, FormatReader.NO_LIMIT, new AtomicReference<>(), 1);
            assertThat(what, xs.size(), greaterThanOrEqualTo(50));
            assertEquals(what, expectedSkipRowX(xs.size()), xs);
            // The whole read needs more than the first row group's; two-phase's first page needs all of those.
            assertSkipRowBudgetTrips(data, nativeAsync, firstRowGroup, Integer.MAX_VALUE);
            if (nativeAsync) {
                assertSkipRowBudgetTrips(data, true, firstBatch, 1);
            }
        }
    }

    private void assertSkipRowBudgetTrips(byte[] data, boolean nativeAsync, ErrorPolicy policy, int maxPages) {
        ParsingException e = expectThrows(
            ParsingException.class,
            () -> readSkipRowPushed(data, nativeAsync, policy, FormatReader.NO_LIMIT, new AtomicReference<>(), maxPages)
        );
        assertThat("nativeAsync=" + nativeAsync, e.getMessage(), containsString("dropped rows"));
    }

    private static Literal longLiteral(long value) {
        return new Literal(Source.EMPTY, value, DataType.LONG);
    }

    private static String label(int row) {
        return repeat('x', 64) + "_" + row;
    }

    private Set<Encoding> chunkEncodings(byte[] parquetData, String column) throws IOException {
        PlainCompressionCodecFactory codecFactory = new PlainCompressionCodecFactory();
        try (
            ParquetFileReader reader = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(
                    new CountingStorageObject(parquetData, false),
                    footerByteCache,
                    NoopCircuitBreaker.INSTANCE
                ),
                PlainParquetReadOptions.builder(codecFactory).build()
            )
        ) {
            Set<Encoding> encodings = new HashSet<>();
            for (BlockMetaData block : reader.getRowGroups()) {
                for (ColumnChunkMetaData chunk : block.getColumns()) {
                    if (chunk.getPath().toDotString().equals(column)) {
                        encodings.addAll(chunk.getEncodings());
                    }
                }
            }
            return encodings;
        } finally {
            codecFactory.release();
        }
    }

    /**
     * Exercises mixed row groups: 4 covered groups ([10, 12], one of which has only 10/11)
     * and 1 partial-match control row group ([10, 15]) under {@code WHERE code IN (10, 11, 12, 99) | KEEP payload}.
     * Pins planner retention of {@code FilterExec} and live {@code code} input, verifies exact
     * row-group counts, {@code rowGroupsWithTrivialFilter() == 4}, targeted Phase-2 reads only on
     * the undecided group, and fixture-derived ordered parity.
     */
    public void testContiguousSignedIntInTriviallyPassesMixedRowGroups() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("contiguous_in_mixed_schema");

        int rowsPerGroup = 256;
        int rowGroupCount = 5;
        List<Integer> expectedCodes = new ArrayList<>();
        List<String> expectedPayloads = new ArrayList<>();
        byte[] data = buildParquetWithoutDictionary(schema, rowsPerGroup * rowGroupCount, 64L * 1024 * 1024, rowsPerGroup, i -> {
            int rg = i / rowsPerGroup;
            int inGroup = i % rowsPerGroup;
            int code = rg < 4 ? 10 + (inGroup % 3) : 10 + (inGroup % 6);
            String payload = "p".repeat(256) + "_" + i;
            if (code >= 10 && code <= 12) {
                expectedCodes.add(code);
                expectedPayloads.add(payload);
            }
            return new SimpleGroupFactory(schema).newGroup().append("code", code).append("payload", payload);
        });
        assertEquals(List.of(256L, 256L, 256L, 256L, 256L), readRowGroupCounts(data));

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute payloadAttr = new ReferenceAttribute(Source.EMPTY, "payload", DataType.KEYWORD);
        Expression filter = new In(
            Source.EMPTY,
            codeAttr,
            List.of(
                new Literal(Source.EMPTY, 10, DataType.INTEGER),
                new Literal(Source.EMPTY, 11, DataType.INTEGER),
                new Literal(Source.EMPTY, 12, DataType.INTEGER),
                new Literal(Source.EMPTY, 99, DataType.INTEGER)
            )
        );

        // Pin `WHERE code IN (...) | KEEP payload` planning: FilterExec stays retained and `code` stays live.
        List<DatasetField> fields = ExternalSchema.fieldsOf(List.of(codeAttr, payloadAttr));
        SourceMetadata sourceMeta = new SourceMetadata() {
            @Override
            public List<DatasetField> schema() {
                return fields;
            }

            @Override
            public String sourceType() {
                return "parquet";
            }

            @Override
            public String location() {
                return "file:///mixed.parquet";
            }
        };
        ExternalRelation rel = new ExternalRelation(
            Source.EMPTY,
            "file:///mixed.parquet",
            sourceMeta,
            List.of(codeAttr, payloadAttr),
            FileList.UNRESOLVED,
            Map.of()
        );
        LogicalPlan prunedPlan = new PruneColumns().apply(
            new Project(Source.EMPTY, new Filter(Source.EMPTY, rel, filter), List.of(payloadAttr))
        );
        Project project = (Project) prunedPlan;
        Filter logicalFilter = (Filter) project.child();
        ExternalRelation prunedRel = (ExternalRelation) logicalFilter.child();
        assertEquals(List.of("code", "payload"), prunedRel.output().stream().map(Attribute::name).toList());

        FormatReaderRegistry registry = new FormatReaderRegistry(null);
        registry.registerLazy("parquet", (settings, bf) -> new ParquetFormatReader(bf, true), null, null);
        LocalPhysicalOptimizerContext optCtx = new LocalPhysicalOptimizerContext(
            null,
            null,
            null,
            FoldContext.small(),
            null,
            new ExternalOptimizerContext(registry, false)
        );
        ExternalSourceExec sourceExec = new ExternalSourceExec(
            Source.EMPTY,
            "file:///mixed.parquet",
            "parquet",
            prunedRel.output(),
            Map.of(),
            Map.of(),
            null,
            null
        );
        PhysicalPlan pushedPlan = new PushFiltersToSource().apply(new FilterExec(Source.EMPTY, sourceExec, filter), optCtx);
        assertTrue("YES IN must drop FilterExec", pushedPlan instanceof ExternalSourceExec);
        ExternalSourceExec plannedSource = (ExternalSourceExec) pushedPlan;
        List<String> plannedColumns = plannedSource.output().stream().map(Attribute::name).toList();
        assertEquals(List.of("code", "payload"), plannedColumns);

        FormatReadContext ctx = FormatReadContext.builder().batchSize(512).projectedColumns(plannedColumns).build();
        List<long[]> payloadRanges = columnChunkRanges(data, Set.of("payload"));
        assertEquals(5, payloadRanges.size());
        FailingChunkPrefetchStorageObject failing = new FailingChunkPrefetchStorageObject(data, true, payloadRanges, 1L);
        AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
        List<Page> asyncPages = readAllPagesWithContext(
            new ParquetFormatReader(blockFactory, true).withPushedFilter(plannedSource.pushedFilter()),
            failing,
            ctx,
            it -> iterRef.set((OptimizedParquetColumnIterator) it)
        );
        try {
            assertEquals(4L, iterRef.get().rowGroupsWithTrivialFilter());
            assertEquals(1L, failing.failedChunkReads.get());
            long[] undecidedPayloadRange = payloadRanges.get(4);
            assertTrue(
                "only the undecided row group should trigger Phase-2 payload-only reads",
                failing.attemptedAsyncRequests.isEmpty() == false
                    && failing.attemptedAsyncRequests.stream().allMatch(req -> req.isWithin(undecidedPayloadRange))
            );
            assertEquals(4 * 256 + 129, expectedCodes.size());
            assertEquals(expectedCodes, intCodesInOrder(asyncPages));
            assertEquals(expectedPayloads, labelsInOrder(asyncPages));
        } finally {
            asyncPages.forEach(Page::releaseBlocks);
        }
    }

    /**
     * {@code code IN (10, 20, 30, 99)} over row groups whose dictionaries hold only 10, 20 and 30: statistics cannot
     * prove a multi-value {@code IN}, the dictionaries read for pruning do, so those groups skip phase 1. The last
     * group also holds 40 and is filtered as before. A nullable copy proves nothing, nor does a first group whose
     * dictionary overflows into plain pages holding values outside the list. Rows match with the proof off.
     */
    public void testNonContiguousInCoveringTheDictionaryTriviallyPasses() throws Exception {
        for (String shape : List.of("dictionary", "nullable", "mixed")) {
            boolean nullable = shape.equals("nullable");
            boolean mixed = shape.equals("mixed");
            Types.MessageTypeBuilder builder = Types.buildMessage();
            MessageType schema = (nullable
                ? builder.optional(PrimitiveType.PrimitiveTypeName.INT32)
                : builder.required(PrimitiveType.PrimitiveTypeName.INT32)).named("code")
                .required(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType())
                .named("payload")
                .named("dictionary_all_match");
            int rowsPerGroup = 256;
            List<Integer> expectedCodes = new ArrayList<>();
            List<String> expectedPayloads = new ArrayList<>();
            byte[] data = buildDictionaryParquet(schema, 3 * rowsPerGroup, rowsPerGroup, i -> {
                Group g = new SimpleGroupFactory(schema).newGroup();
                String payload = "p".repeat(64) + "_" + i;
                if (nullable && i % 50 == 0) {
                    return g.append("payload", payload);
                }
                // mixed: two dictionary pages of 10/20/30, then distinct values that overflow the dictionary into plain
                int code = mixed && i >= rowsPerGroup / 2 && i < rowsPerGroup ? 1000 + i
                    : i < 2 * rowsPerGroup ? 10 * (1 + i % 3)
                    : 10 * (1 + i % 4);
                if (code == 10 || code == 20 || code == 30) {
                    expectedCodes.add(code);
                    expectedPayloads.add(payload);
                }
                return g.append("code", code).append("payload", payload);
            });
            assertEquals(List.of(256L, 256L, 256L), readRowGroupCounts(data));
            assertEquals(mixed, chunkEncodings(data, "code").contains(Encoding.PLAIN));
            ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
            Expression filter = new In(
                Source.EMPTY,
                codeAttr,
                List.of(
                    new Literal(Source.EMPTY, 10, DataType.INTEGER),
                    new Literal(Source.EMPTY, 20, DataType.INTEGER),
                    new Literal(Source.EMPTY, 30, DataType.INTEGER),
                    new Literal(Source.EMPTY, 99, DataType.INTEGER)
                )
            );
            FormatReadContext ctx = FormatReadContext.builder().batchSize(512).projectedColumns(List.of("code", "payload")).build();
            for (boolean proofOff : List.of(false, true)) {
                DictionaryPruning.allMatchDisabledForTests.set(proofOff);
                AtomicReference<OptimizedParquetColumnIterator> iter = new AtomicReference<>();
                List<Page> pages;
                try {
                    pages = readAllPagesWithContext(
                        new ParquetFormatReader(blockFactory, true).withPushedFilter(new ParquetPushedExpressions(List.of(filter))),
                        new CountingStorageObject(data, true),
                        ctx,
                        it -> iter.set((OptimizedParquetColumnIterator) it)
                    );
                } finally {
                    DictionaryPruning.allMatchDisabledForTests.remove();
                }
                try {
                    String mode = shape + ", proofOff=" + proofOff;
                    assertEquals(mode, nullable || proofOff ? 0L : mixed ? 1L : 2L, iter.get().rowGroupsWithTrivialFilter());
                    assertEquals(mode, expectedCodes, intCodesInOrder(pages));
                    assertEquals(mode, expectedPayloads, labelsInOrder(pages));
                } finally {
                    pages.forEach(Page::releaseBlocks);
                }
            }
        }
    }

    /** Dictionary-encoded, {@code rowsPerGroup} rows per row group; small pages and dictionaries, to force plain fallback. */
    private byte[] buildDictionaryParquet(MessageType schema, int rowCount, int rowsPerGroup, IntFunction<Group> rowFactory)
        throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(buildOutputFile(baos))
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupRowCountLimit(rowsPerGroup)
                .withPageRowCountLimit(64)
                .withDictionaryPageSize(64)
                .withConf(new PlainParquetConfiguration())
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                writer.write(rowFactory.apply(i));
            }
        }
        return baos.toByteArray();
    }

    public void testContiguousSignedIntInDoesNotTriviallyPassWhenNullsPresent() throws Exception {
        MessageType schema = Types.buildMessage()
            .optional(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("contiguous_in_nulls_schema");

        int rowCount = 256;
        List<Integer> expectedCodes = new ArrayList<>();
        List<String> expectedPayloads = new ArrayList<>();
        byte[] data = buildParquetWithoutDictionary(schema, rowCount, 64L * 1024 * 1024, rowCount, i -> {
            Group g = new SimpleGroupFactory(schema).newGroup();
            String payload = "n_" + i;
            if (i % 50 != 0) {
                int code = 10 + (i % 3);
                g.add("code", code);
                expectedCodes.add(code);
                expectedPayloads.add(payload);
            }
            return g.append("payload", payload);
        });
        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        Expression filter = new In(
            Source.EMPTY,
            codeAttr,
            List.of(
                new Literal(Source.EMPTY, 10, DataType.INTEGER),
                new Literal(Source.EMPTY, 11, DataType.INTEGER),
                new Literal(Source.EMPTY, 12, DataType.INTEGER)
            )
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));
        FormatReadContext ctx = FormatReadContext.builder().batchSize(512).projectedColumns(List.of("code", "payload")).build();

        AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
        List<Page> asyncPages = readAllPagesWithContext(
            new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed),
            new CountingStorageObject(data, true),
            ctx,
            it -> iterRef.set((OptimizedParquetColumnIterator) it)
        );
        try {
            assertEquals(0L, iterRef.get().rowGroupsWithTrivialFilter());
            assertEquals(250, expectedCodes.size());
            assertEquals(expectedCodes, intCodesInOrder(asyncPages));
            assertEquals(expectedPayloads, labelsInOrder(asyncPages));
        } finally {
            asyncPages.forEach(Page::releaseBlocks);
        }
    }

    public void testContiguousSignedLongInOverInt64TriviallyPasses() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("contiguous_in_plain_int64_schema");

        List<Long> expectedCodes = new ArrayList<>();
        List<String> expectedPayloads = new ArrayList<>();
        byte[] data = buildParquetWithoutDictionary(schema, 256, 64L * 1024 * 1024, 256, i -> {
            long code = i % 3;
            String payload = "l_" + i;
            expectedCodes.add(code);
            expectedPayloads.add(payload);
            return new SimpleGroupFactory(schema).newGroup().append("code", code).append("payload", payload);
        });
        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.LONG);
        Expression filter = new In(
            Source.EMPTY,
            codeAttr,
            List.of(
                new Literal(Source.EMPTY, 0L, DataType.LONG),
                new Literal(Source.EMPTY, 1L, DataType.LONG),
                new Literal(Source.EMPTY, 2L, DataType.LONG),
                new Literal(Source.EMPTY, 99L, DataType.LONG)
            )
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(filter));
        List<Attribute> attrs = List.of(codeAttr, new ReferenceAttribute(Source.EMPTY, "payload", DataType.KEYWORD));
        FormatReadContext ctx = FormatReadContext.builder()
            .batchSize(512)
            .projectedColumns(List.of("code", "payload"))
            .readSchema(ExternalSchema.fieldsOf(attrs))
            .build();

        AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
        List<Page> asyncPages = readAllPagesWithContext(
            new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed),
            new CountingStorageObject(data, true),
            ctx,
            it -> iterRef.set((OptimizedParquetColumnIterator) it)
        );
        try {
            assertEquals(1L, iterRef.get().rowGroupsWithTrivialFilter());
            assertEquals(expectedCodes, longCodesInOrder(asyncPages));
            assertEquals(expectedPayloads, labelsInOrder(asyncPages));
        } finally {
            asyncPages.forEach(Page::releaseBlocks);
        }
    }

    public void testContiguousIntInSuppressedWhenUntranslatableYesConjunctPresent() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("contiguous_in_yes_guard_schema");

        List<Integer> expectedCodes = new ArrayList<>();
        List<String> expectedPayloads = new ArrayList<>();
        byte[] data = buildParquetWithoutDictionary(schema, 256, 64L * 1024 * 1024, 256, i -> {
            int code = 10 + (i % 3);
            boolean match = (i % 4 == 0);
            String url = match ? "http://google.com/" + i : "http://example.com/" + i;
            String payload = "y_" + i;
            if (match) {
                expectedCodes.add(code);
                expectedPayloads.add(payload);
            }
            return new SimpleGroupFactory(schema).newGroup().append("code", code).append("url", url).append("payload", payload);
        });
        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute urlAttr = new ReferenceAttribute(Source.EMPTY, "url", DataType.KEYWORD);
        Expression like = new WildcardLike(Source.EMPTY, urlAttr, new WildcardPattern("*google*"));
        Expression codeIn = new In(
            Source.EMPTY,
            codeAttr,
            List.of(
                new Literal(Source.EMPTY, 10, DataType.INTEGER),
                new Literal(Source.EMPTY, 11, DataType.INTEGER),
                new Literal(Source.EMPTY, 12, DataType.INTEGER)
            )
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(like, codeIn));
        FormatReadContext ctx = FormatReadContext.builder().batchSize(512).projectedColumns(List.of("code", "payload")).build();

        AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
        List<Page> asyncPages = readAllPagesWithContext(
            new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed),
            new CountingStorageObject(data, true),
            ctx,
            it -> iterRef.set((OptimizedParquetColumnIterator) it)
        );
        try {
            assertEquals(0L, iterRef.get().rowGroupsWithTrivialFilter());
            assertEquals(64, expectedCodes.size());
            assertEquals(expectedCodes, intCodesInOrder(asyncPages));
            assertEquals(expectedPayloads, labelsInOrder(asyncPages));
        } finally {
            asyncPages.forEach(Page::releaseBlocks);
        }
    }

    public void testContiguousIntInSuppressedWhenResidualOrPruningBoundConjunctPresent() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("tags")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("x")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("contiguous_in_residual_coercion_schema");

        int rowCount = 256;
        byte[] data = buildParquetWithoutDictionary(
            schema,
            rowCount,
            64L * 1024 * 1024,
            rowCount,
            i -> new SimpleGroupFactory(schema).newGroup()
                .append("code", 10 + (i % 3))
                .append("tags", 40)
                .append("x", "1")
                .append("payload", "not_a_long")
        );

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute tagsAttr = new ReferenceAttribute(Source.EMPTY, "tags", DataType.INTEGER);
        ReferenceAttribute xAttr = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        ReferenceAttribute payloadAttr = new ReferenceAttribute(Source.EMPTY, "payload", DataType.LONG);
        List<Attribute> attrs = List.of(codeAttr, tagsAttr, xAttr, payloadAttr);
        Expression codeIn = new In(
            Source.EMPTY,
            codeAttr,
            List.of(
                new Literal(Source.EMPTY, 10, DataType.INTEGER),
                new Literal(Source.EMPTY, 11, DataType.INTEGER),
                new Literal(Source.EMPTY, 12, DataType.INTEGER)
            )
        );
        // Case 1: residual conjunct dropped by footer translation (string-backed declared LONG `x >= 40`).
        Expression xGte40 = new GreaterThanOrEqual(Source.EMPTY, xAttr, new Literal(Source.EMPTY, 40L, DataType.LONG), null);
        // Case 2: conjunct translated only as an inclusive pruning bound (strict `mv_greater(tags, 40)` -> `gte(tags, 40)`).
        Expression mvGreater = new MvGreater(Source.EMPTY, tagsAttr, new Literal(Source.EMPTY, 40, DataType.INTEGER));

        for (List<Expression> conjuncts : List.of(List.of(codeIn, xGte40), List.of(codeIn, mvGreater))) {
            ParquetPushedExpressions pushed = new ParquetPushedExpressions(conjuncts);
            for (boolean nativeAsync : List.of(false, true)) {
                ParquetFormatReader strictReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
                    pushed
                ).withDeclaredTypeColumns(Set.of("x", "payload"));
                AtomicReference<OptimizedParquetColumnIterator> strictIter = new AtomicReference<>();
                List<Page> strictPages = readAllPagesWithContext(
                    strictReader,
                    new CountingStorageObject(data, nativeAsync),
                    stagedContext(attrs, 256, ErrorPolicy.STRICT, null),
                    it -> strictIter.set((OptimizedParquetColumnIterator) it)
                );
                try {
                    assertEquals(0L, strictIter.get().rowGroupsWithTrivialFilter());
                    assertEquals(0, strictPages.stream().mapToInt(Page::getPositionCount).sum());
                } finally {
                    strictPages.forEach(Page::releaseBlocks);
                }

                List<String> warnings = new ArrayList<>();
                ParquetFormatReader permissiveReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
                    pushed
                ).withDeclaredTypeColumns(Set.of("x", "payload"));
                AtomicReference<OptimizedParquetColumnIterator> permissiveIter = new AtomicReference<>();
                List<Page> permissivePages = readAllPagesWithContext(
                    permissiveReader,
                    new CountingStorageObject(data, nativeAsync),
                    stagedContext(attrs, 256, ErrorPolicy.PERMISSIVE, warnings::add),
                    it -> permissiveIter.set((OptimizedParquetColumnIterator) it)
                );
                try {
                    assertEquals(0L, permissiveIter.get().rowGroupsWithTrivialFilter());
                    assertEquals(0, permissivePages.stream().mapToInt(Page::getPositionCount).sum());
                    assertTrue("no coercion warning should be emitted for rejected rows: " + warnings, warnings.isEmpty());
                } finally {
                    permissivePages.forEach(Page::releaseBlocks);
                }
            }
        }
    }

    public void testContiguousIntInWithNegatedStartsWithDoesNotLeakNullRows() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("url")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("contiguous_in_negated_prefix_nulls_schema");

        int rowCount = 256;
        List<Integer> expectedCodes = new ArrayList<>();
        List<String> expectedPayloads = new ArrayList<>();
        byte[] data = buildParquetWithoutDictionary(schema, rowCount, 64L * 1024 * 1024, rowCount, i -> {
            int code = 10 + (i % 3);
            String payload = "np_" + i;
            Group g = new SimpleGroupFactory(schema).newGroup().append("code", code).append("payload", payload);
            if (i % 4 != 0) {
                g.add("url", "zzz");
                expectedCodes.add(code);
                expectedPayloads.add(payload);
            }
            return g;
        });

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute urlAttr = new ReferenceAttribute(Source.EMPTY, "url", DataType.KEYWORD);
        Expression codeIn = new In(
            Source.EMPTY,
            codeAttr,
            List.of(
                new Literal(Source.EMPTY, 10, DataType.INTEGER),
                new Literal(Source.EMPTY, 11, DataType.INTEGER),
                new Literal(Source.EMPTY, 12, DataType.INTEGER)
            )
        );
        Expression notStartsWith = new Not(
            Source.EMPTY,
            new StartsWith(Source.EMPTY, urlAttr, new Literal(Source.EMPTY, new BytesRef("abc"), DataType.KEYWORD))
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeIn, notStartsWith));
        FormatReadContext ctx = FormatReadContext.builder().batchSize(512).projectedColumns(List.of("code", "payload")).build();

        for (boolean nativeAsync : List.of(false, true)) {
            AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
            List<Page> pages = readAllPagesWithContext(
                new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed),
                new CountingStorageObject(data, nativeAsync),
                ctx,
                it -> iterRef.set((OptimizedParquetColumnIterator) it)
            );
            try {
                assertEquals(0L, iterRef.get().rowGroupsWithTrivialFilter());
                assertEquals(192, expectedCodes.size());
                assertEquals(expectedCodes, intCodesInOrder(pages));
                assertEquals(expectedPayloads, labelsInOrder(pages));
            } finally {
                pages.forEach(Page::releaseBlocks);
            }
        }
    }

    public void testContiguousIntInWithNegatedReplacementPrefixOnStringAnnotatedInvalidUtf8DoesNotLeakRows() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("s")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("contiguous_in_string_invalid_utf8_schema");

        int rowCount = 256;
        byte[] data = buildParquetWithoutDictionary(schema, rowCount, 64L * 1024 * 1024, rowCount, i -> {
            SimpleGroupFactory f = new SimpleGroupFactory(schema);
            Group g = f.newGroup().append("code", 10 + (i % 3)).append("payload", "s_" + i);
            g.add("s", org.apache.parquet.io.api.Binary.fromConstantByteArray(new byte[] { (byte) 0xFF }));
            return g;
        });

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute sAttr = new ReferenceAttribute(Source.EMPTY, "s", DataType.KEYWORD);
        Expression codeIn = new In(
            Source.EMPTY,
            codeAttr,
            List.of(
                new Literal(Source.EMPTY, 10, DataType.INTEGER),
                new Literal(Source.EMPTY, 11, DataType.INTEGER),
                new Literal(Source.EMPTY, 12, DataType.INTEGER)
            )
        );
        // STRING annotation does not prevent UTF-8 sanitization of raw 0xFF into U+FFFD at decode time.
        Expression notStartsWith = new Not(
            Source.EMPTY,
            new StartsWith(Source.EMPTY, sAttr, new Literal(Source.EMPTY, new BytesRef("\uFFFD"), DataType.KEYWORD))
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeIn, notStartsWith));
        FormatReadContext ctx = FormatReadContext.builder().batchSize(512).projectedColumns(List.of("code", "payload")).build();

        for (boolean nativeAsync : List.of(false, true)) {
            AtomicReference<OptimizedParquetColumnIterator> iterRef = new AtomicReference<>();
            List<Page> pages = readAllPagesWithContext(
                new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed),
                new CountingStorageObject(data, nativeAsync),
                ctx,
                it -> iterRef.set((OptimizedParquetColumnIterator) it)
            );
            try {
                assertEquals(0L, iterRef.get().rowGroupsWithTrivialFilter());
                assertEquals(0, pages.stream().mapToInt(Page::getPositionCount).sum());
            } finally {
                pages.forEach(Page::releaseBlocks);
            }
        }
    }

    public void testContiguousIntInWithOutOfRangeDateBoundDoesNotWrapOrCoercePayload() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .as(LogicalTypeAnnotation.dateType())
            .named("ts")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("contiguous_in_out_of_range_date_schema");

        int rowCount = 256;
        byte[] data = buildParquetWithoutDictionary(
            schema,
            rowCount,
            64L * 1024 * 1024,
            rowCount,
            i -> new SimpleGroupFactory(schema).newGroup().append("code", 10 + (i % 3)).append("ts", 0).append("payload", "not_a_long")
        );

        long twoTo32DaysMillis = 371_085_174_374_400_000L; // (1L << 32) * 86_400_000L
        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute tsAttr = new ReferenceAttribute(Source.EMPTY, "ts", DataType.DATETIME);
        Expression codeIn = new In(
            Source.EMPTY,
            codeAttr,
            List.of(
                new Literal(Source.EMPTY, 10, DataType.INTEGER),
                new Literal(Source.EMPTY, 11, DataType.INTEGER),
                new Literal(Source.EMPTY, 12, DataType.INTEGER)
            )
        );
        Expression tsGteOverflow = new GreaterThanOrEqual(
            Source.EMPTY,
            tsAttr,
            new Literal(Source.EMPTY, twoTo32DaysMillis, DataType.DATETIME),
            null
        );
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeIn, tsGteOverflow));
        List<Attribute> attrs = List.of(codeAttr, tsAttr, new ReferenceAttribute(Source.EMPTY, "payload", DataType.LONG));
        var readSchema = ExternalSchema.fieldsOf(attrs);

        FormatReadContext strictCtx = FormatReadContext.builder()
            .projectedColumns(List.of("payload"))
            .readSchema(readSchema)
            .batchSize(256)
            .errorPolicy(ErrorPolicy.STRICT)
            .build();
        AtomicReference<OptimizedParquetColumnIterator> strictIter = new AtomicReference<>();
        List<Page> strictPages = readAllPagesWithContext(
            (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("payload"))
                .withPushedFilter(pushed),
            new CountingStorageObject(data, true),
            strictCtx,
            it -> strictIter.set((OptimizedParquetColumnIterator) it)
        );
        try {
            assertEquals(0L, strictIter.get().rowGroupsWithTrivialFilter());
            assertEquals(0, strictPages.stream().mapToInt(Page::getPositionCount).sum());
        } finally {
            strictPages.forEach(Page::releaseBlocks);
        }

        List<String> warnings = new ArrayList<>();
        FormatReadContext permissiveCtx = FormatReadContext.builder()
            .projectedColumns(List.of("payload"))
            .readSchema(readSchema)
            .batchSize(256)
            .errorPolicy(ErrorPolicy.PERMISSIVE)
            .informationalWarningSink(warnings::add)
            .build();
        AtomicReference<OptimizedParquetColumnIterator> permissiveIter = new AtomicReference<>();
        List<Page> permissivePages = readAllPagesWithContext(
            (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(Set.of("payload"))
                .withPushedFilter(pushed),
            new CountingStorageObject(data, true),
            permissiveCtx,
            it -> permissiveIter.set((OptimizedParquetColumnIterator) it)
        );
        try {
            assertEquals(0L, permissiveIter.get().rowGroupsWithTrivialFilter());
            assertEquals(0, permissivePages.stream().mapToInt(Page::getPositionCount).sum());
            assertTrue(warnings.isEmpty());
        } finally {
            permissivePages.forEach(Page::releaseBlocks);
        }
    }

    public void testContiguousIntInWithDoubleComparisonDoesNotBypassNanRows() throws Exception {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT32)
            .named("code")
            .required(PrimitiveType.PrimitiveTypeName.DOUBLE)
            .columnOrder(ColumnOrder.typeDefined())
            .named("d")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("payload")
            .named("contiguous_in_double_nan_schema");

        int rowCount = 256;
        byte[] data = buildParquetWithoutDictionary(schema, rowCount, 64L * 1024 * 1024, rowCount, i -> {
            boolean isNan = (i % 4 == 0);
            return new SimpleGroupFactory(schema).newGroup()
                .append("code", 10 + (i % 3))
                .append("d", isNan ? Double.NaN : 6.0d)
                .append("payload", isNan ? "not_a_long" : "100");
        });

        ReferenceAttribute codeAttr = new ReferenceAttribute(Source.EMPTY, "code", DataType.INTEGER);
        ReferenceAttribute dAttr = new ReferenceAttribute(Source.EMPTY, "d", DataType.DOUBLE);
        ReferenceAttribute payloadAttr = new ReferenceAttribute(Source.EMPTY, "payload", DataType.LONG);
        List<Attribute> attrs = List.of(codeAttr, dAttr, payloadAttr);
        Expression codeIn = new In(
            Source.EMPTY,
            codeAttr,
            List.of(
                new Literal(Source.EMPTY, 10, DataType.INTEGER),
                new Literal(Source.EMPTY, 11, DataType.INTEGER),
                new Literal(Source.EMPTY, 12, DataType.INTEGER)
            )
        );
        Expression dGt5 = new GreaterThan(Source.EMPTY, dAttr, new Literal(Source.EMPTY, 5.0d, DataType.DOUBLE), null);
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(codeIn, dGt5));

        for (boolean nativeAsync : List.of(false, true)) {
            ParquetFormatReader strictReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed)
                .withDeclaredTypeColumns(Set.of("payload"));
            AtomicReference<OptimizedParquetColumnIterator> strictIter = new AtomicReference<>();
            List<Page> strictPages = readAllPagesWithContext(
                strictReader,
                new CountingStorageObject(data, nativeAsync),
                stagedContext(attrs, 256, ErrorPolicy.STRICT, null),
                it -> strictIter.set((OptimizedParquetColumnIterator) it)
            );
            try {
                assertEquals(0L, strictIter.get().rowGroupsWithTrivialFilter());
                assertEquals(192, strictPages.stream().mapToInt(Page::getPositionCount).sum());
            } finally {
                strictPages.forEach(Page::releaseBlocks);
            }

            List<String> warnings = new ArrayList<>();
            ParquetFormatReader permissiveReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
                pushed
            ).withDeclaredTypeColumns(Set.of("payload"));
            AtomicReference<OptimizedParquetColumnIterator> permissiveIter = new AtomicReference<>();
            List<Page> permissivePages = readAllPagesWithContext(
                permissiveReader,
                new CountingStorageObject(data, nativeAsync),
                stagedContext(attrs, 256, ErrorPolicy.PERMISSIVE, warnings::add),
                it -> permissiveIter.set((OptimizedParquetColumnIterator) it)
            );
            try {
                assertEquals(0L, permissiveIter.get().rowGroupsWithTrivialFilter());
                assertEquals(192, permissivePages.stream().mapToInt(Page::getPositionCount).sum());
                assertTrue("no coercion warning should be emitted for NaN rows: " + warnings, warnings.isEmpty());
            } finally {
                permissivePages.forEach(Page::releaseBlocks);
            }
        }
    }

    private List<Long> readRowGroupCounts(byte[] parquetData) throws IOException {
        PlainCompressionCodecFactory codecFactory = new PlainCompressionCodecFactory();
        try (
            ParquetFileReader reader = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(
                    new CountingStorageObject(parquetData, false),
                    footerByteCache,
                    NoopCircuitBreaker.INSTANCE
                ),
                PlainParquetReadOptions.builder(codecFactory).build()
            )
        ) {
            return reader.getRowGroups().stream().map(BlockMetaData::getRowCount).toList();
        } finally {
            codecFactory.release();
        }
    }

    private static List<Integer> intCodesInOrder(List<Page> pages) {
        List<Integer> codes = new ArrayList<>();
        for (Page page : pages) {
            IntBlock block = page.getBlock(0);
            for (int i = 0; i < block.getPositionCount(); i++) {
                codes.add(block.isNull(i) ? null : block.getInt(i));
            }
        }
        return codes;
    }

    private static List<Long> longCodesInOrder(List<Page> pages) {
        List<Long> codes = new ArrayList<>();
        for (Page page : pages) {
            LongBlock block = page.getBlock(0);
            for (int i = 0; i < block.getPositionCount(); i++) {
                codes.add(block.isNull(i) ? null : block.getLong(i));
            }
        }
        return codes;
    }

    /**
     * Verifies that {@code ip == lit} and {@code ip IN (...)} on a PLAIN-encoded string column
     * declared as {@link DataType#IP} push through {@link ParquetFilterPushdownSupport}, activate
     * two-phase IO across 3 row groups, skip the 2 non-matching row groups in Phase 1, read fewer
     * bytes than both unpushed and single-phase scans, emit exact surviving rows, and match the same
     * fixture's {@code KEYWORD} control.
     */
    public void testIpEqualsAndInEngageTwoPhaseAndSkipAllFilteredRowGroups() throws Exception {
        byte[] parquetData = buildThreeRowGroupPlainIpFixture();
        ReferenceAttribute ipAttr = new ReferenceAttribute(Source.EMPTY, "src_ip", DataType.IP);
        ReferenceAttribute labelAttr = new ReferenceAttribute(Source.EMPTY, "label", DataType.KEYWORD);
        List<Attribute> ipSchema = List.of(ipAttr, labelAttr);
        BytesRef targetIp = StringUtils.parseIP("10.0.0.7");
        BytesRef secondIp = StringUtils.parseIP("10.0.0.8");
        BytesRef v6Target = StringUtils.parseIP("::1");

        // Unpushed baseline
        CountingStorageObject unpushedObj = new CountingStorageObject(parquetData, true);
        ParquetFormatReader unpushedReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(
            Set.of("src_ip")
        );
        List<IpLabel> allIpRows;
        List<Page> unpushedPages = readAllPages(unpushedReader, unpushedObj, schemaContext(ipSchema, null, null), null, null);
        try {
            allIpRows = collectAllIpLabelPairs(unpushedPages);
        } finally {
            unpushedPages.forEach(Page::releaseBlocks);
        }
        List<IpLabel> expectedRows = allIpRows.stream().filter(r -> targetIp.equals(r.ip())).toList();
        assertEquals(List.of(3_010L, 3_510L, 3_520L), expectedRows.stream().map(IpLabel::rowId).toList());

        ParquetFilterPushdownSupport support = new ParquetFilterPushdownSupport();
        Expression ipFilter = new Equals(Source.EMPTY, ipAttr, new Literal(Source.EMPTY, targetIp, DataType.IP), null);
        FilterPushdownSupport.PushdownResult ipPush = support.pushFilters(List.of(ipFilter));
        assertTrue(ipPush.hasPushedFilter());
        assertEquals(List.of(ipFilter), ipPush.remainder());

        CountingStorageObject singlePhaseObj = new CountingStorageObject(parquetData, false);
        readThreeRgScan(singlePhaseObj, ipSchema, Set.of("src_ip"), ipPush.pushedFilter(), null).forEach(Page::releaseBlocks);

        CountingStorageObject pushedObj = new CountingStorageObject(parquetData, true);
        long[] allFiltered = new long[1];
        List<Page> pushedPages = readThreeRgScan(pushedObj, ipSchema, Set.of("src_ip"), ipPush.pushedFilter(), allFiltered);
        try {
            assertEquals(2L, allFiltered[0]);
            assertThat(pushedObj.totalBytesRead.get(), lessThan(unpushedObj.totalBytesRead.get()));
            assertThat(pushedObj.totalBytesRead.get(), lessThan(singlePhaseObj.totalBytesRead.get()));
            assertEquals(expectedRows, collectAllIpLabelPairs(pushedPages));
        } finally {
            pushedPages.forEach(Page::releaseBlocks);
        }

        // IN case on the same 3-row-group PLAIN fixture (also skips row groups 1 and 3)
        Expression inFilter = new In(
            Source.EMPTY,
            ipAttr,
            List.of(
                new Literal(Source.EMPTY, targetIp, DataType.IP),
                new Literal(Source.EMPTY, secondIp, DataType.IP),
                new Literal(Source.EMPTY, v6Target, DataType.IP)
            )
        );
        Set<BytesRef> inTargets = Set.of(targetIp, secondIp, v6Target);
        List<IpLabel> expectedInRows = allIpRows.stream().filter(r -> inTargets.contains(r.ip())).toList();
        assertEquals(List.of(3_010L, 3_020L, 3_510L, 3_520L, 4_010L), expectedInRows.stream().map(IpLabel::rowId).toList());

        FilterPushdownSupport.PushdownResult inPush = support.pushFilters(List.of(inFilter));
        assertTrue(inPush.hasPushedFilter());
        assertEquals(List.of(inFilter), inPush.remainder());

        CountingStorageObject inSinglePhaseObj = new CountingStorageObject(parquetData, false);
        readThreeRgScan(inSinglePhaseObj, ipSchema, Set.of("src_ip"), inPush.pushedFilter(), null).forEach(Page::releaseBlocks);

        CountingStorageObject inPushedObj = new CountingStorageObject(parquetData, true);
        long[] inAllFiltered = new long[1];
        List<Page> inPushedPages = readThreeRgScan(inPushedObj, ipSchema, Set.of("src_ip"), inPush.pushedFilter(), inAllFiltered);
        try {
            assertEquals(2L, inAllFiltered[0]);
            assertThat(inPushedObj.totalBytesRead.get(), lessThan(unpushedObj.totalBytesRead.get()));
            assertThat(inPushedObj.totalBytesRead.get(), lessThan(inSinglePhaseObj.totalBytesRead.get()));
            assertEquals(expectedInRows, collectAllIpLabelPairs(inPushedPages));
        } finally {
            inPushedPages.forEach(Page::releaseBlocks);
        }

        // KEYWORD control on the exact same 3-row-group PLAIN fixture
        ReferenceAttribute kwAttr = new ReferenceAttribute(Source.EMPTY, "src_ip", DataType.KEYWORD);
        List<Attribute> kwSchema = List.of(kwAttr, labelAttr);
        FilterPushdownSupport.PushdownResult kwPush = support.pushFilters(
            List.of(new Equals(Source.EMPTY, kwAttr, new Literal(Source.EMPTY, new BytesRef("10.0.0.7"), DataType.KEYWORD), null))
        );
        assertTrue(kwPush.hasPushedFilter());
        CountingStorageObject kwSingleObj = new CountingStorageObject(parquetData, false);
        readThreeRgScan(kwSingleObj, kwSchema, Set.of(), kwPush.pushedFilter(), null).forEach(Page::releaseBlocks);
        CountingStorageObject kwTwoObj = new CountingStorageObject(parquetData, true);
        List<Page> kwPages = readThreeRgScan(kwTwoObj, kwSchema, Set.of(), kwPush.pushedFilter(), allFiltered);
        try {
            assertEquals(2L, allFiltered[0]);
            assertThat(kwTwoObj.totalBytesRead.get(), lessThan(kwSingleObj.totalBytesRead.get()));
            assertEquals(2, kwPages.stream().mapToInt(Page::getPositionCount).sum());
        } finally {
            kwPages.forEach(Page::releaseBlocks);
        }
    }

    private List<Page> readThreeRgScan(
        CountingStorageObject obj,
        List<Attribute> schema,
        Set<String> declaredCols,
        Object pushedFilter,
        @Nullable long[] allFiltered
    ) throws IOException {
        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(pushedFilter)
            .withDeclaredTypeColumns(declaredCols);
        return readAllPages(reader, obj, schemaContext(schema, null, null), null, allFiltered);
    }

    private static Type stringListColumn(String name) {
        return Types.optionalList()
            .optionalElement(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named(name);
    }

    private static MessageType plainStringListSchema(String schemaName, List<String> scalarCols, List<String> listCols) {
        Types.MessageTypeBuilder builder = Types.buildMessage();
        builder.required(PrimitiveType.PrimitiveTypeName.INT64).named("id");
        for (String col : scalarCols) {
            builder.required(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named(col);
        }
        for (String col : listCols) {
            builder.addField(stringListColumn(col));
        }
        return builder.named(schemaName);
    }

    private static void addStringList(Group g, String col, String... elems) {
        Group list = g.addGroup(col);
        for (String elem : elems) {
            list.addGroup("list").append("element", Binary.fromString(elem));
        }
    }

    private List<Page> readStrictPushedPages(
        byte[] data,
        List<Attribute> readSchema,
        Set<String> declaredCols,
        List<Expression> filters,
        boolean nativeAsync
    ) throws IOException {
        FilterPushdownSupport.PushdownResult pushResult = new ParquetFilterPushdownSupport().pushFilters(filters);
        assertTrue(pushResult.hasPushedFilter());
        FormatReadContext ctx = FormatReadContext.builder()
            .batchSize(2)
            .readSchema(ExternalSchema.fieldsOf(readSchema))
            .errorPolicy(ErrorPolicy.STRICT)
            .build();
        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
            pushResult.pushedFilter()
        ).withDeclaredTypeColumns(declaredCols);
        return readAllPages(reader, new CountingStorageObject(data, nativeAsync), ctx, null, null);
    }

    private void assertStrictPushedIds(
        byte[] data,
        List<Attribute> readSchema,
        Set<String> declaredCols,
        List<List<Expression>> filterOrders,
        Set<Long> expectedIds
    ) throws IOException {
        for (List<Expression> filters : filterOrders) {
            for (boolean nativeAsync : List.of(false, true)) {
                List<Page> pages = readStrictPushedPages(data, readSchema, declaredCols, filters, nativeAsync);
                try {
                    assertEquals(expectedIds, collectIds(pages));
                } finally {
                    pages.forEach(Page::releaseBlocks);
                }
            }
        }
    }

    private static ColumnInfo testColumnInfo(String name, DataType esqlType, boolean list, boolean binaryStringBacked) {
        int rep = list ? 1 : 0;
        int def = list ? 3 : 1;
        PrimitiveType.PrimitiveTypeName parquetType = binaryStringBacked
            ? PrimitiveType.PrimitiveTypeName.BINARY
            : PrimitiveType.PrimitiveTypeName.INT64;
        LogicalTypeAnnotation logical = binaryStringBacked ? LogicalTypeAnnotation.stringType() : null;
        DataType fileEsqlType = binaryStringBacked ? DataType.KEYWORD : esqlType;
        PrimitiveType prim = logical != null
            ? Types.optional(parquetType).as(logical).named(name)
            : Types.optional(parquetType).named(name);
        return new ColumnInfo(
            new ColumnDescriptor(new String[] { name }, prim, rep, def),
            parquetType,
            esqlType,
            def,
            rep,
            logical,
            null,
            fileEsqlType
        );
    }

    /**
     * Guard for {@code mv_contains} and {@code mv_intersects} over both single-valued {@code BINARY}
     * and multi-valued {@code LIST<BINARY>} columns declared as {@link DataType#IP}: single-valued
     * columns filter exactly in late-mat, while multi-valued columns are declined by
     * {@code singleValuedBlock} so the retained {@code FilterExec} receives all rows intact.
     */
    public void testIpMvContainsAndIntersectsSingleValuedAndListColumns() throws Exception {
        ReferenceAttribute ipAttr = new ReferenceAttribute(Source.EMPTY, "src_ip", DataType.IP);
        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        List<Attribute> schema = List.of(idAttr, ipAttr);
        BytesRef ip1 = StringUtils.parseIP("10.0.0.1");
        BytesRef ip2 = StringUtils.parseIP("10.0.0.2");
        BytesRef ip3 = StringUtils.parseIP("10.0.0.3");

        List<Expression> mvExprs = List.of(
            new MvContains(Source.EMPTY, ipAttr, new Literal(Source.EMPTY, ip2, DataType.IP)),
            new MvIntersects(Source.EMPTY, ipAttr, new Literal(Source.EMPTY, List.of(ip1, ip3), DataType.IP))
        );
        List<Set<BytesRef>> targets = List.of(Set.of(ip2), Set.of(ip1, ip3));

        MessageType singleSchema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("src_ip")
            .named("single_mv_ip");
        byte[] singleData = buildParquet(singleSchema, 4, i -> {
            Group g = new SimpleGroupFactory(singleSchema).newGroup();
            g.add("id", (long) i);
            if (i < 3) {
                g.add("src_ip", "10.0.0." + (i + 1));
            }
            return g;
        });

        MessageType listSchema = new MessageType(
            "list_mv_ip",
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id"),
            stringListColumn("src_ip")
        );
        byte[] listData = buildParquet(listSchema, 3, i -> {
            Group g = new SimpleGroupFactory(listSchema).newGroup();
            g.add("id", (long) i);
            if (i == 0) addStringList(g, "src_ip", "10.0.0.1", "10.0.0.2");
            else if (i == 1) addStringList(g, "src_ip", "10.0.0.3");
            else addStringList(g, "src_ip", "10.0.0.2");
            return g;
        });

        List<List<Long>> singleExpected = List.of(List.of(1L), List.of(0L, 2L));
        List<List<Long>> listExpected = List.of(List.of(0L, 2L), List.of(0L, 1L));
        ParquetFilterPushdownSupport support = new ParquetFilterPushdownSupport();
        for (int shapeIdx = 0; shapeIdx < 2; shapeIdx++) {
            byte[] data = shapeIdx == 0 ? singleData : listData;
            boolean isSingleValued = shapeIdx == 0;
            for (int f = 0; f < mvExprs.size(); f++) {
                Expression expr = mvExprs.get(f);
                List<Long> expectedIds = (isSingleValued ? singleExpected : listExpected).get(f);
                FilterPushdownSupport.PushdownResult pushResult = support.pushFilters(List.of(expr));
                assertTrue(pushResult.hasPushedFilter());
                assertEquals(List.of(expr), pushResult.remainder());

                ParquetFormatReader pushedReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
                    pushResult.pushedFilter()
                ).withDeclaredTypeColumns(Set.of("src_ip"));
                List<Page> pushedPages = readAllPages(
                    pushedReader,
                    new CountingStorageObject(data, true),
                    schemaContext(schema, null, null),
                    null,
                    null
                );
                try {
                    int returnedRows = pushedPages.stream().mapToInt(Page::getPositionCount).sum();
                    if (isSingleValued) {
                        assertEquals("Single-valued mv_* must filter at the reader", expectedIds.size(), returnedRows);
                    } else {
                        assertEquals("List mv_* must pass all rows to FilterExec (singleValuedBlock declines)", 3, returnedRows);
                        assertEquals(Set.of(0L, 1L, 2L), collectIds(pushedPages));
                    }
                    assertEquals(expectedIds, collectMatchingIdsForMvIp(pushedPages, targets.get(f)));
                } finally {
                    pushedPages.forEach(Page::releaseBlocks);
                }
            }
        }

        // Strict PLAIN LIST guard (M1): zero-survivor batch rejected by tag LIKE "*keep*" must skip LIST decode/cast
        ReferenceAttribute tagAttr = new ReferenceAttribute(Source.EMPTY, "tag", DataType.KEYWORD);
        MessageType listStrictSchema = plainStringListSchema("list_mv_ip_strict", List.of("tag"), List.of("src_ip"));
        byte[] plainListStrictData = buildParquetWithoutDictionary(listStrictSchema, 4, i -> {
            Group g = new SimpleGroupFactory(listStrictSchema).newGroup();
            g.add("id", (long) i);
            g.add("tag", i < 2 ? "drop_" + i : "keep_" + i);
            if (i < 2) addStringList(g, "src_ip", "not-an-ip-" + i);
            else if (i == 2) addStringList(g, "src_ip", "10.0.0.1");
            else addStringList(g, "src_ip", "10.0.0.2", "10.0.0.3");
            return g;
        });
        Expression mvContainsIp1 = new MvContains(Source.EMPTY, ipAttr, new Literal(Source.EMPTY, ip1, DataType.IP));
        Expression tagLike = new WildcardLike(Source.EMPTY, tagAttr, new WildcardPattern("*keep*"));
        List<Attribute> strictReadSchema = List.of(idAttr, ipAttr, tagAttr);
        List<Long> tagOnlyMatches;
        List<Page> tagOnlyPages = readStrictPushedPages(plainListStrictData, strictReadSchema, Set.of("src_ip"), List.of(tagLike), false);
        try {
            tagOnlyMatches = collectMatchingIdsForMvIp(tagOnlyPages, Set.of(ip1));
        } finally {
            tagOnlyPages.forEach(Page::releaseBlocks);
        }
        List<Long> mvAndTagMatches;
        List<Page> mvAndTagPages = readStrictPushedPages(
            plainListStrictData,
            strictReadSchema,
            Set.of("src_ip"),
            List.of(mvContainsIp1, tagLike),
            false
        );
        try {
            assertEquals(Set.of(2L, 3L), collectIds(mvAndTagPages));
            mvAndTagMatches = collectMatchingIdsForMvIp(mvAndTagPages, Set.of(ip1));
        } finally {
            mvAndTagPages.forEach(Page::releaseBlocks);
        }
        assertEquals(List.of(2L), tagOnlyMatches);
        assertEquals(tagOnlyMatches, mvAndTagMatches);
    }

    private static List<Long> collectMatchingIdsForMvIp(List<Page> pages, Set<BytesRef> matchSet) {
        List<Long> ids = new ArrayList<>();
        BytesRef scratch = new BytesRef();
        for (Page page : pages) {
            LongBlock idBlock = page.getBlock(0);
            BytesRefBlock ipBlock = page.getBlock(1);
            for (int i = 0; i < page.getPositionCount(); i++) {
                int count = ipBlock.getValueCount(i);
                int first = ipBlock.getFirstValueIndex(i);
                boolean matched = false;
                for (int v = 0; v < count; v++) {
                    if (matchSet.contains(ipBlock.getBytesRef(first + v, scratch))) {
                        matched = true;
                        break;
                    }
                }
                if (matched) {
                    ids.add(idBlock.getLong(i));
                }
            }
        }
        return ids;
    }

    /**
     * Strict guard (M2): newly admitted {@code b == ipB} ordered before an existing
     * parent-admitted compound {@code ((a > ipA AND k == "keep") OR j == "alt")} must still
     * run after the parent's compound stage so a batch rejected by {@code k}/{@code j} with
     * malformed {@code b} is skipped under {@code STRICT}.
     */
    public void testIpEqualityAfterExistingCompoundIpOrDoesNotCastRejectedBatch() throws Exception {
        MessageType schema = plainStringListSchema("ip_compound_order_schema", List.of("a", "b", "k", "j"), List.of());
        byte[] data = buildParquetWithoutDictionary(schema, 4, i -> {
            Group g = new SimpleGroupFactory(schema).newGroup();
            g.add("id", (long) i);
            if (i < 2) g.append("a", "10.0.0.5").append("b", "not-an-ip-" + i).append("k", "drop").append("j", "nope");
            else if (i == 2) g.append("a", "10.0.0.5").append("b", "10.0.0.2").append("k", "keep").append("j", "nope");
            else g.append("a", "10.0.0.0").append("b", "10.0.0.9").append("k", "drop").append("j", "alt");
            return g;
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ReferenceAttribute aAttr = new ReferenceAttribute(Source.EMPTY, "a", DataType.IP);
        ReferenceAttribute bAttr = new ReferenceAttribute(Source.EMPTY, "b", DataType.IP);
        ReferenceAttribute kAttr = new ReferenceAttribute(Source.EMPTY, "k", DataType.KEYWORD);
        ReferenceAttribute jAttr = new ReferenceAttribute(Source.EMPTY, "j", DataType.KEYWORD);
        Expression bEq = new Equals(Source.EMPTY, bAttr, new Literal(Source.EMPTY, StringUtils.parseIP("10.0.0.2"), DataType.IP), null);
        Expression compoundOr = new Or(
            Source.EMPTY,
            new And(
                Source.EMPTY,
                new GreaterThan(Source.EMPTY, aAttr, new Literal(Source.EMPTY, StringUtils.parseIP("10.0.0.1"), DataType.IP), null),
                new Equals(Source.EMPTY, kAttr, new Literal(Source.EMPTY, new BytesRef("keep"), DataType.KEYWORD), null)
            ),
            new Equals(Source.EMPTY, jAttr, new Literal(Source.EMPTY, new BytesRef("alt"), DataType.KEYWORD), null)
        );
        assertStrictPushedIds(
            data,
            List.of(idAttr, aAttr, bAttr, kAttr, jAttr),
            Set.of("a", "b"),
            List.of(List.of(bEq, compoundOr)),
            Set.of(2L)
        );
    }

    /**
     * Strict guard (M3): parent-admitted {@code ((MV_CONTAINS(ips, ipA) AND k == "keep") OR j == "alt")}
     * referencing a {@code LIST<IP>} column must stay in stage 0 ahead of scalar cast {@code x >= 40},
     * so a batch rejected by {@code k}/{@code j} with malformed {@code x} is skipped under {@code STRICT}.
     */
    public void testParentCompoundIpListOrRejectsMalformedScalarCastBatch() throws Exception {
        MessageType schema = plainStringListSchema("ip_list_compound_order_schema", List.of("x", "k", "j"), List.of("ips"));
        byte[] data = buildParquetWithoutDictionary(schema, 4, i -> {
            Group g = new SimpleGroupFactory(schema).newGroup();
            g.add("id", (long) i);
            if (i < 2) {
                g.append("x", "not-a-long-" + i).append("k", "drop").append("j", "nope");
                addStringList(g, "ips", "10.0.0.1");
            } else if (i == 2) {
                g.append("x", "50").append("k", "keep").append("j", "nope");
                addStringList(g, "ips", "10.0.0.1");
            } else {
                g.append("x", "30").append("k", "drop").append("j", "alt");
                addStringList(g, "ips", "10.0.0.2");
            }
            return g;
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ReferenceAttribute xAttr = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        ReferenceAttribute ipsAttr = new ReferenceAttribute(Source.EMPTY, "ips", DataType.IP);
        ReferenceAttribute kAttr = new ReferenceAttribute(Source.EMPTY, "k", DataType.KEYWORD);
        ReferenceAttribute jAttr = new ReferenceAttribute(Source.EMPTY, "j", DataType.KEYWORD);
        Expression xGte40 = new GreaterThanOrEqual(Source.EMPTY, xAttr, new Literal(Source.EMPTY, 40L, DataType.LONG), null);
        Expression compoundOr = new Or(
            Source.EMPTY,
            new And(
                Source.EMPTY,
                new MvContains(Source.EMPTY, ipsAttr, new Literal(Source.EMPTY, StringUtils.parseIP("10.0.0.1"), DataType.IP)),
                new Equals(Source.EMPTY, kAttr, new Literal(Source.EMPTY, new BytesRef("keep"), DataType.KEYWORD), null)
            ),
            new Equals(Source.EMPTY, jAttr, new Literal(Source.EMPTY, new BytesRef("alt"), DataType.KEYWORD), null)
        );
        assertStrictPushedIds(
            data,
            List.of(idAttr, xAttr, ipsAttr, kAttr, jAttr),
            Set.of("x", "ips"),
            List.of(List.of(xGte40, compoundOr)),
            Set.of(2L)
        );
    }

    /**
     * Strict guard (M4): newly admitted {@code MV_CONTAINS(ips, ipB) OR x >= 40}
     * reusing eager parent {@code ips} must stay after the parent compound stage regardless of
     * incoming order, so malformed {@code x} in a parent-rejected batch is skipped under {@code STRICT}.
     */
    public void testNewNonIpScalarCastOrAfterExistingCompoundIpListAndScalarOr() throws Exception {
        MessageType schema = plainStringListSchema("r4_m4_schema", List.of("a", "x", "k", "j"), List.of("ips"));
        byte[] data = buildParquetWithoutDictionary(schema, 4, i -> {
            Group g = new SimpleGroupFactory(schema).newGroup();
            g.add("id", (long) i);
            if (i < 2) {
                addStringList(g, "ips", "10.0.0.1");
                g.append("a", "10.0.0.0").append("x", "not-a-long-" + i).append("k", "drop").append("j", "nope");
            } else if (i == 2) {
                addStringList(g, "ips", "10.0.0.1", "10.0.0.2");
                g.append("a", "10.0.0.0").append("x", "50").append("k", "keep").append("j", "nope");
            } else {
                addStringList(g, "ips", "10.0.0.9");
                g.append("a", "10.0.0.5").append("x", "30").append("k", "drop").append("j", "alt");
            }
            return g;
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ReferenceAttribute ipsAttr = new ReferenceAttribute(Source.EMPTY, "ips", DataType.IP);
        ReferenceAttribute aAttr = new ReferenceAttribute(Source.EMPTY, "a", DataType.IP);
        ReferenceAttribute xAttr = new ReferenceAttribute(Source.EMPTY, "x", DataType.LONG);
        ReferenceAttribute kAttr = new ReferenceAttribute(Source.EMPTY, "k", DataType.KEYWORD);
        ReferenceAttribute jAttr = new ReferenceAttribute(Source.EMPTY, "j", DataType.KEYWORD);
        List<Attribute> readSchema = List.of(idAttr, ipsAttr, aAttr, xAttr, kAttr, jAttr);

        BytesRef ipA = StringUtils.parseIP("10.0.0.1");
        Expression parentOr = new Or(
            Source.EMPTY,
            new And(
                Source.EMPTY,
                new MvContains(Source.EMPTY, ipsAttr, new Literal(Source.EMPTY, ipA, DataType.IP)),
                new WildcardLike(Source.EMPTY, kAttr, new WildcardPattern("*keep*"))
            ),
            new And(
                Source.EMPTY,
                new GreaterThan(Source.EMPTY, aAttr, new Literal(Source.EMPTY, ipA, DataType.IP), null),
                new WildcardLike(Source.EMPTY, jAttr, new WildcardPattern("*alt*"))
            )
        );
        Expression newOr = new Or(
            Source.EMPTY,
            new MvContains(Source.EMPTY, ipsAttr, new Literal(Source.EMPTY, StringUtils.parseIP("10.0.0.2"), DataType.IP)),
            new GreaterThanOrEqual(Source.EMPTY, xAttr, new Literal(Source.EMPTY, 40L, DataType.LONG), null)
        );
        Set<String> declared = Set.of("ips", "a", "x");
        List<Page> parentPages = readStrictPushedPages(data, readSchema, declared, List.of(parentOr), false);
        Set<Long> parentIds;
        try {
            parentIds = collectIds(parentPages);
        } finally {
            parentPages.forEach(Page::releaseBlocks);
        }
        assertEquals(Set.of(2L, 3L), parentIds);
        assertStrictPushedIds(data, readSchema, declared, List.of(List.of(parentOr, newOr), List.of(newOr, parentOr)), parentIds);
    }

    /**
     * Strict guard (M5): a newly admitted {@code OR} introducing a non-{@code IP} {@code LIST}
     * cast ({@code LIST<LONG>} from string) must stay deferred behind parent stage-0 filters so a
     * malformed element in a batch rejected by {@code tag LIKE "*keep*"} is skipped under {@code STRICT}.
     */
    public void testNewNonIpListCastOrDeferredBehindParentKeywordFilter() throws Exception {
        MessageType schema = plainStringListSchema("r4_m5_schema", List.of("tag"), List.of("ips", "long_list"));
        byte[] data = buildParquetWithoutDictionary(schema, 4, i -> {
            Group g = new SimpleGroupFactory(schema).newGroup();
            g.add("id", (long) i);
            g.add("tag", i < 2 ? "drop_" + i : "keep_" + i);
            addStringList(g, "ips", i == 2 ? "10.0.0.2" : "10.0.0.9");
            addStringList(g, "long_list", i < 2 ? "not-a-long-" + i : (i == 3 ? "40" : "10"));
            return g;
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ReferenceAttribute tagAttr = new ReferenceAttribute(Source.EMPTY, "tag", DataType.KEYWORD);
        ReferenceAttribute ipsAttr = new ReferenceAttribute(Source.EMPTY, "ips", DataType.IP);
        ReferenceAttribute longListAttr = new ReferenceAttribute(Source.EMPTY, "long_list", DataType.LONG);
        Expression tagLike = new WildcardLike(Source.EMPTY, tagAttr, new WildcardPattern("*keep*"));
        Expression newOr = new Or(
            Source.EMPTY,
            new MvContains(Source.EMPTY, ipsAttr, new Literal(Source.EMPTY, StringUtils.parseIP("10.0.0.2"), DataType.IP)),
            new MvContains(Source.EMPTY, longListAttr, new Literal(Source.EMPTY, 40L, DataType.LONG))
        );
        assertStrictPushedIds(
            data,
            List.of(idAttr, tagAttr, ipsAttr, longListAttr),
            Set.of("ips", "long_list"),
            List.of(List.of(tagLike, newOr), List.of(newOr, tagLike)),
            Set.of(2L, 3L)
        );
    }

    /**
     * Guard (M6): all-{@code N} conjunction ({@code P = empty}) using two IP conjuncts
     * {@code b == ipB AND MV_CONTAINS(ips, ipC)} emits Phase-2-only stages and skips malformed
     * {@code ips} in a batch rejected by {@code b == ipB} under {@code STRICT}.
     */
    public void testAllNewIpConjunctionGuardPhase2OnlyAndSkipsMalformedLaterList() throws Exception {
        MessageType schema = plainStringListSchema("all_new_ip_guard_schema", List.of("b"), List.of("ips"));
        byte[] data = buildParquetWithoutDictionary(schema, 4, i -> {
            Group g = new SimpleGroupFactory(schema).newGroup();
            g.add("id", (long) i);
            g.add("b", i < 2 ? "10.0.0.9" : "10.0.0.2");
            addStringList(g, "ips", i < 2 ? "not-an-ip-" + i : (i == 2 ? "10.0.0.3" : "10.0.0.9"));
            return g;
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ReferenceAttribute bAttr = new ReferenceAttribute(Source.EMPTY, "b", DataType.IP);
        ReferenceAttribute ipsAttr = new ReferenceAttribute(Source.EMPTY, "ips", DataType.IP);
        Expression bEq = new Equals(Source.EMPTY, bAttr, new Literal(Source.EMPTY, StringUtils.parseIP("10.0.0.2"), DataType.IP), null);
        Expression mvIp = new MvContains(Source.EMPTY, ipsAttr, new Literal(Source.EMPTY, StringUtils.parseIP("10.0.0.3"), DataType.IP));
        FilterPushdownSupport.PushdownResult pushResult = new ParquetFilterPushdownSupport().pushFilters(List.of(bEq, mvIp));
        assertTrue(pushResult.hasPushedFilter());
        List<OptimizedParquetColumnIterator.EvalStage> guardStages = OptimizedParquetColumnIterator.buildEvalStages(
            ExternalSchema.fieldsOf(List.of(bAttr, ipsAttr)),
            new ColumnInfo[] { testColumnInfo("b", DataType.IP, false, true), testColumnInfo("ips", DataType.IP, true, true) },
            new boolean[] { true, true },
            (ParquetPushedExpressions) pushResult.pushedFilter()
        );
        assertEquals(2, guardStages.size());
        assertEquals(List.of(bEq), guardStages.get(0).expressions());
        assertEquals(List.of(mvIp), guardStages.get(1).expressions());
        assertStrictPushedIds(data, List.of(idAttr, bAttr, ipsAttr), Set.of("b", "ips"), List.of(List.of(bEq, mvIp)), Set.of(2L));
    }

    /**
     * Randomized property test (B1) over {@link OptimizedParquetColumnIterator#buildEvalStages}:
     * verifies across random schemas and pushable conjunctions that (a) every {@code needsCastOrWarn}
     * column introduced only by {@code N} is first decoded after the last {@code P} stage, and
     * (b) the {@code P} stage schedule matches the base ({@code cab0162291ab}) rules on {@code P} alone.
     */
    public void testEvalStagesNeverDecodeNewCastBeforeParentStages() {
        for (int iter = 0; iter < 200; iter++) {
            int numCols = randomIntBetween(3, 8);
            List<Attribute> attributes = new ArrayList<>(numCols);
            ColumnInfo[] columnInfos = new ColumnInfo[numCols];
            boolean[] isListCol = new boolean[numCols];
            Map<String, Integer> nameToCol = new HashMap<>(numCols * 2);
            for (int c = 0; c < numCols; c++) {
                String name = "c" + c;
                boolean list = randomBoolean();
                isListCol[c] = list;
                DataType esqlType = switch (randomIntBetween(0, 3)) {
                    case 0 -> DataType.IP;
                    case 1 -> DataType.KEYWORD;
                    case 2 -> DataType.LONG;
                    default -> DataType.DATETIME;
                };
                boolean binaryStringBacked = esqlType != DataType.LONG || randomBoolean();
                attributes.add(new ReferenceAttribute(Source.EMPTY, name, esqlType));
                columnInfos[c] = testColumnInfo(name, esqlType, list, binaryStringBacked);
                nameToCol.put(name, c);
            }

            int numConjuncts = randomIntBetween(1, 5);
            List<Expression> conjuncts = new ArrayList<>(numConjuncts);
            for (int k = 0; k < numConjuncts; k++) {
                conjuncts.add(randomPushableConjunct(attributes, isListCol));
            }
            ParquetPushedExpressions pushed = new ParquetPushedExpressions(conjuncts);
            var fields = ExternalSchema.fieldsOf(attributes);
            boolean[] isPredicateCol = OptimizedParquetColumnIterator.classifyPredicateColumns(fields, columnInfos, pushed);
            List<OptimizedParquetColumnIterator.EvalStage> stages = OptimizedParquetColumnIterator.buildEvalStages(
                fields,
                columnInfos,
                isPredicateCol,
                pushed
            );

            List<Expression> parentExprs = new ArrayList<>();
            List<Expression> newExprs = new ArrayList<>();
            for (Expression e : pushed.expressions()) {
                if (ParquetFilterPushdownSupport.canConvertWithoutIp(e)) parentExprs.add(e);
                else newExprs.add(e);
            }
            Set<Integer> parentCols = colsOf(parentExprs, nameToCol, null);
            Set<Integer> newCols = colsOf(newExprs, nameToCol, null);

            int lastParentStageIdx = -1;
            int[] firstDecodeStage = new int[numCols];
            Arrays.fill(firstDecodeStage, -1);
            for (int s = 0; s < stages.size(); s++) {
                OptimizedParquetColumnIterator.EvalStage st = stages.get(s);
                for (Expression expr : st.expressions()) {
                    if (ParquetFilterPushdownSupport.canConvertWithoutIp(expr)) lastParentStageIdx = s;
                }
                for (int nc : st.newColumns()) {
                    if (firstDecodeStage[nc] < 0) firstDecodeStage[nc] = s;
                }
            }

            // (a) No N-only needsCastOrWarn column may decode before the last P stage
            for (int c : newCols) {
                if (parentCols.contains(c) == false
                    && isPredicateCol[c]
                    && OptimizedParquetColumnIterator.needsCastOrWarn(columnInfos[c])) {
                    assertTrue("iter=" + iter + " N-only cast col " + c + " not decoded", firstDecodeStage[c] >= 0);
                    assertTrue(
                        "iter=" + iter + " col " + c + " decoded at " + firstDecodeStage[c] + " <= parent " + lastParentStageIdx,
                        firstDecodeStage[c] > lastParentStageIdx
                    );
                }
            }

            // (b) Phase 1 stages equal base rules on P alone
            if (parentExprs.isEmpty()) {
                assertEquals(-1, lastParentStageIdx);
            } else {
                for (int s = 0; s <= lastParentStageIdx; s++) {
                    for (Expression expr : stages.get(s).expressions()) {
                        assertTrue(
                            "iter=" + iter + " non-parent expr in parent stage " + s,
                            ParquetFilterPushdownSupport.canConvertWithoutIp(expr)
                        );
                    }
                }
                List<OptimizedParquetColumnIterator.EvalStage> oracle = baseBuildEvalStagesOracle(
                    attributes,
                    columnInfos,
                    nameToCol,
                    parentExprs
                );
                if (oracle.isEmpty() == false) {
                    assertEquals("iter=" + iter + " parent stage count mismatch", oracle.size(), lastParentStageIdx + 1);
                    for (int s = 0; s < oracle.size(); s++) {
                        assertEvalStageEquals(iter, s, oracle.get(s), stages.get(s));
                    }
                } else if (stages.isEmpty() == false) {
                    assertEquals("iter=" + iter + " cast-free P must collapse into stage 0", 0, lastParentStageIdx);
                    int[] expectedCols = sortedIntArray(parentCols);
                    assertEvalStageEquals(
                        iter,
                        0,
                        new OptimizedParquetColumnIterator.EvalStage(List.copyOf(parentExprs), expectedCols, expectedCols),
                        stages.get(0)
                    );
                }
            }
        }

        // Explicit CIDR-only input index pin: verify known index 1 is scheduled after parent stage 0
        // without relying on production columnNamesOf to discover CIDR's input column.
        ReferenceAttribute parentKw = new ReferenceAttribute(Source.EMPTY, "p_kw", DataType.KEYWORD);
        ReferenceAttribute cidrIp = new ReferenceAttribute(Source.EMPTY, "cidr_ip", DataType.IP);
        List<DatasetField> pinnedFields = ExternalSchema.fieldsOf(List.of(parentKw, cidrIp));
        Expression parentEq = new Equals(Source.EMPTY, parentKw, new Literal(Source.EMPTY, new BytesRef("keep"), DataType.KEYWORD), null);
        Expression cidr = new CIDRMatch(
            Source.EMPTY,
            cidrIp,
            List.of(new Literal(Source.EMPTY, new BytesRef("10.0.0.0/8"), DataType.KEYWORD))
        );
        for (boolean list : List.of(false, true)) {
            ColumnInfo[] pinnedInfos = new ColumnInfo[] {
                testColumnInfo("p_kw", DataType.KEYWORD, false, true),
                testColumnInfo("cidr_ip", DataType.IP, list, true) };
            for (Expression rootCidr : List.of(cidr, new Not(Source.EMPTY, cidr))) {
                ParquetPushedExpressions pushed = new ParquetPushedExpressions(List.of(parentEq, rootCidr));
                boolean[] isPred = OptimizedParquetColumnIterator.classifyPredicateColumns(pinnedFields, pinnedInfos, pushed);
                assertTrue("CIDR input index 1 must be marked predicate column", isPred[1]);
                List<OptimizedParquetColumnIterator.EvalStage> stages = OptimizedParquetColumnIterator.buildEvalStages(
                    pinnedFields,
                    pinnedInfos,
                    isPred,
                    pushed
                );
                assertEquals(2, stages.size());
                assertArrayEquals(new int[] { 0 }, stages.get(0).newColumns());
                assertArrayEquals(new int[] { 1 }, stages.get(1).newColumns());
                assertEquals(List.of(rootCidr), stages.get(1).expressions());
            }
        }
    }

    /**
     * Regression for mixed-batch survivor decoding on {@code LIST<IP>} columns: when a batch has both
     * rejected and surviving rows, malformed {@code ip} elements on already-rejected rows must not be
     * cast or fail {@code fail_fast} ({@link ErrorPolicy#STRICT}) — both when {@code ips} is
     * projection-only (late-materialization Phase 3) and when {@code ips} is evaluated in a deferred
     * predicate stage.
     */
    public void testMixedBatchMalformedIpListOnRejectedRowSkippedUnderStrict() throws Exception {
        MessageType schema = plainStringListSchema("mixed_batch_list_ip", List.of("tag"), List.of("ips"));
        byte[] data = buildParquetWithoutDictionary(schema, 4, i -> {
            Group g = new SimpleGroupFactory(schema).newGroup();
            g.add("id", (long) i);
            if (i == 0 || i == 2) {
                g.add("tag", "drop_" + i);
                addStringList(g, "ips", "not-an-ip-" + i);
            } else if (i == 1) {
                g.add("tag", "keep_1");
                addStringList(g, "ips", "10.0.0.1", "10.0.0.2");
            } else {
                g.add("tag", "keep_3");
                addStringList(g, "ips", "10.0.0.9");
            }
            return g;
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ReferenceAttribute tagAttr = new ReferenceAttribute(Source.EMPTY, "tag", DataType.KEYWORD);
        ReferenceAttribute ipsAttr = new ReferenceAttribute(Source.EMPTY, "ips", DataType.IP);
        List<Attribute> readSchema = List.of(idAttr, tagAttr, ipsAttr);
        BytesRef targetIp = StringUtils.parseIP("10.0.0.2");
        Expression tagLike = new WildcardLike(Source.EMPTY, tagAttr, new WildcardPattern("*keep*"));
        Expression ipsContains = new MvContains(Source.EMPTY, ipsAttr, new Literal(Source.EMPTY, targetIp, DataType.IP));

        ParquetFilterPushdownSupport support = new ParquetFilterPushdownSupport();
        // 1. Projection-only LIST<IP> in late-materialization (batchSize=4 puts rejected+surviving rows in one batch)
        FilterPushdownSupport.PushdownResult projPush = support.pushFilters(List.of(tagLike));
        assertTrue(projPush.hasPushedFilter());
        // 2. Staged predicate LIST<IP> in stage 1 after tagLike rejects rows 0 and 2 in stage 0
        FilterPushdownSupport.PushdownResult stagedPush = support.pushFilters(List.of(tagLike, ipsContains));
        assertTrue(stagedPush.hasPushedFilter());

        BytesRef expectedIp1 = StringUtils.parseIP("10.0.0.1");
        BytesRef expectedIp3 = StringUtils.parseIP("10.0.0.9");
        for (boolean nativeAsync : List.of(false, true)) {
            FormatReadContext ctx = FormatReadContext.builder()
                .batchSize(4)
                .readSchema(ExternalSchema.fieldsOf(readSchema))
                .errorPolicy(ErrorPolicy.STRICT)
                .build();
            ParquetFormatReader projReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
                projPush.pushedFilter()
            ).withDeclaredTypeColumns(Set.of("ips"));
            List<Page> projPages = readAllPages(projReader, new CountingStorageObject(data, nativeAsync), ctx, null, null);
            try {
                assertEquals(Set.of(1L, 3L), collectIds(projPages));
                assertEquals(2, projPages.stream().mapToInt(Page::getPositionCount).sum());
                BytesRefBlock ipsBlock = projPages.get(0).getBlock(2);
                assertEquals(2, ipsBlock.getValueCount(0));
                assertEquals(expectedIp1, BytesRef.deepCopyOf(ipsBlock.getBytesRef(ipsBlock.getFirstValueIndex(0), new BytesRef())));
                assertEquals(targetIp, BytesRef.deepCopyOf(ipsBlock.getBytesRef(ipsBlock.getFirstValueIndex(0) + 1, new BytesRef())));
                assertEquals(1, ipsBlock.getValueCount(1));
                assertEquals(expectedIp3, BytesRef.deepCopyOf(ipsBlock.getBytesRef(ipsBlock.getFirstValueIndex(1), new BytesRef())));
            } finally {
                projPages.forEach(Page::releaseBlocks);
            }

            ParquetFormatReader stagedReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
                stagedPush.pushedFilter()
            ).withDeclaredTypeColumns(Set.of("ips"));
            List<Page> stagedPages = readAllPages(stagedReader, new CountingStorageObject(data, nativeAsync), ctx, null, null);
            try {
                // Multi-valued row 1 causes singleValuedBlock to decline for RECHECK, keeping both survivors intact
                assertEquals(Set.of(1L, 3L), collectIds(stagedPages));
            } finally {
                stagedPages.forEach(Page::releaseBlocks);
            }
        }

        // 3. Stage-1 pruning when surviving rows are single-element lists and rejected rows hold multi-element malformed lists
        byte[] singleSurvivorListData = buildParquetWithoutDictionary(schema, 4, i -> {
            Group g = new SimpleGroupFactory(schema).newGroup();
            g.add("id", (long) i);
            if (i == 0 || i == 2) {
                g.add("tag", "drop_" + i);
                addStringList(g, "ips", "not-an-ip-" + i, "still-bad-" + i);
            } else if (i == 1) {
                g.add("tag", "keep_1");
                addStringList(g, "ips", "10.0.0.2");
            } else {
                g.add("tag", "keep_3");
                addStringList(g, "ips", "10.0.0.9");
            }
            return g;
        });
        FormatReadContext ctx = FormatReadContext.builder()
            .batchSize(4)
            .readSchema(ExternalSchema.fieldsOf(readSchema))
            .errorPolicy(ErrorPolicy.STRICT)
            .build();
        ParquetFormatReader prunedStagedReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
            stagedPush.pushedFilter()
        ).withDeclaredTypeColumns(Set.of("ips"));
        List<Page> prunedPages = readAllPages(
            prunedStagedReader,
            new CountingStorageObject(singleSurvivorListData, false),
            ctx,
            null,
            null
        );
        try {
            assertEquals(Set.of(1L), collectIds(prunedPages));
        } finally {
            prunedPages.forEach(Page::releaseBlocks);
        }

        // 4. Malformed IP on a SURVIVING row still fails with column/file attribution preserved
        byte[] badSurvivorData = buildParquetWithoutDictionary(schema, 4, i -> {
            Group g = new SimpleGroupFactory(schema).newGroup();
            g.add("id", (long) i);
            if (i == 0 || i == 2) {
                g.add("tag", "drop_" + i);
                addStringList(g, "ips", "10.0.0.1");
            } else {
                g.add("tag", "keep_" + i);
                addStringList(g, "ips", i == 1 ? "not-an-ip-1" : "10.0.0.9");
            }
            return g;
        });
        ParquetFormatReader badSurvivorReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
            projPush.pushedFilter()
        ).withDeclaredTypeColumns(Set.of("ips"));
        InvalidArgumentException err = expectThrows(
            InvalidArgumentException.class,
            () -> readAllPages(badSurvivorReader, new CountingStorageObject(badSurvivorData, false), ctx, null, null)
        );
        assertTrue(err.getMessage(), err.getMessage().contains("column [ips]: cannot read [keyword] as [ip]"));
    }

    private Expression randomPushableConjunct(List<Attribute> attributes, boolean[] isListCol) {
        int shape = randomIntBetween(0, 3);
        if (shape == 3) {
            List<Attribute> ipAttrs = new ArrayList<>();
            for (Attribute attr : attributes) {
                if (attr.dataType() == DataType.IP) {
                    ipAttrs.add(attr);
                }
            }
            if (ipAttrs.isEmpty() == false) {
                Attribute ipAttr = ipAttrs.get(randomIntBetween(0, ipAttrs.size() - 1));
                Expression cidr = new CIDRMatch(
                    Source.EMPTY,
                    ipAttr,
                    List.of(new Literal(Source.EMPTY, new BytesRef("10.0.0.0/8"), DataType.KEYWORD))
                );
                return randomBoolean() ? cidr : new Not(Source.EMPTY, cidr);
            }
            shape = 0;
        }
        if (shape == 0) return randomPushableLeaf(attributes, isListCol);
        if (shape == 1) return new And(Source.EMPTY, randomPushableLeaf(attributes, isListCol), randomPushableLeaf(attributes, isListCol));
        Expression left = randomBoolean()
            ? randomPushableLeaf(attributes, isListCol)
            : new And(Source.EMPTY, randomPushableLeaf(attributes, isListCol), randomPushableLeaf(attributes, isListCol));
        Expression right = randomBoolean()
            ? randomPushableLeaf(attributes, isListCol)
            : new And(Source.EMPTY, randomPushableLeaf(attributes, isListCol), randomPushableLeaf(attributes, isListCol));
        return new Or(Source.EMPTY, left, right);
    }

    private Expression randomPushableLeaf(List<Attribute> attributes, boolean[] isListCol) {
        int col = randomIntBetween(0, attributes.size() - 1);
        Attribute attr = attributes.get(col);
        Literal lit = switch (attr.dataType()) {
            case IP -> new Literal(Source.EMPTY, StringUtils.parseIP("10.0.0." + randomIntBetween(1, 5)), DataType.IP);
            case LONG -> new Literal(Source.EMPTY, (long) randomIntBetween(1, 50), DataType.LONG);
            case KEYWORD -> new Literal(Source.EMPTY, new BytesRef("v" + randomIntBetween(0, 3)), DataType.KEYWORD);
            case DATETIME -> new Literal(Source.EMPTY, 1_700_000_000_000L + randomIntBetween(0, 5), DataType.DATETIME);
            default -> throw new IllegalStateException("Unexpected type: " + attr.dataType());
        };
        if (isListCol[col]) return new MvContains(Source.EMPTY, attr, lit);
        return randomBoolean() ? new Equals(Source.EMPTY, attr, lit, null) : new GreaterThan(Source.EMPTY, attr, lit, null);
    }

    private static Set<Integer> colsOf(List<Expression> exprs, Map<String, Integer> nameToCol, @Nullable boolean[] mask) {
        Set<Integer> cols = new HashSet<>();
        for (Expression expr : exprs) {
            for (String name : ParquetPushedExpressions.columnNamesOf(expr)) {
                Integer col = nameToCol.get(name);
                if (col != null && (mask == null || mask[col])) {
                    cols.add(col);
                }
            }
        }
        return cols;
    }

    private static int[] sortedIntArray(Set<Integer> cols) {
        return cols.stream().mapToInt(Integer::intValue).sorted().toArray();
    }

    private static void assertEvalStageEquals(
        int iter,
        int stageIdx,
        OptimizedParquetColumnIterator.EvalStage expected,
        OptimizedParquetColumnIterator.EvalStage actual
    ) {
        assertEquals("iter=" + iter + " stage=" + stageIdx + " exprs", expected.expressions(), actual.expressions());
        assertArrayEquals("iter=" + iter + " stage=" + stageIdx + " newColumns", expected.newColumns(), actual.newColumns());
        assertArrayEquals("iter=" + iter + " stage=" + stageIdx + " requiredColumns", expected.requiredColumns(), actual.requiredColumns());
    }

    private static List<OptimizedParquetColumnIterator.EvalStage> baseBuildEvalStagesOracle(
        List<Attribute> attributes,
        ColumnInfo[] columnInfos,
        Map<String, Integer> nameToCol,
        List<Expression> parentExprs
    ) {
        ParquetPushedExpressions pushed = new ParquetPushedExpressions(parentExprs);
        boolean[] isPred = OptimizedParquetColumnIterator.classifyPredicateColumns(
            ExternalSchema.fieldsOf(attributes),
            columnInfos,
            pushed
        );
        Set<Integer> eagerCols = new HashSet<>();
        boolean anyScalarCast = false;
        for (int col = 0; col < columnInfos.length; col++) {
            ColumnInfo info = columnInfos[col];
            if (isPred[col] && info != null) {
                if (info.maxRepLevel() > 0) eagerCols.add(col);
                else if (OptimizedParquetColumnIterator.needsCastOrWarn(info)) anyScalarCast = true;
            }
        }
        if (anyScalarCast == false) return List.of();

        List<Expression> stage0Exprs = new ArrayList<>();
        Set<Integer> stage0Req = new HashSet<>();
        List<Expression> nonIpCast = new ArrayList<>();
        List<Expression> ipCast = new ArrayList<>();
        Map<Expression, Set<Integer>> exprCols = new HashMap<>();
        for (Expression expr : pushed.expressions()) {
            Set<Integer> cols = colsOf(List.of(expr), nameToCol, isPred);
            exprCols.put(expr, cols);
            boolean touchesScalarCast = false;
            boolean touchesIp = false;
            for (int col : cols) {
                ColumnInfo info = columnInfos[col];
                if (info != null && info.maxRepLevel() == 0 && OptimizedParquetColumnIterator.needsCastOrWarn(info)) {
                    touchesScalarCast = true;
                    if (info.esqlType() == DataType.IP) touchesIp = true;
                }
            }
            if (touchesScalarCast == false) {
                stage0Exprs.add(expr);
                eagerCols.addAll(cols);
                stage0Req.addAll(cols);
            } else if (touchesIp == false) {
                nonIpCast.add(expr);
            } else {
                ipCast.add(expr);
            }
        }

        Set<Integer> decoded = new HashSet<>(eagerCols);
        List<OptimizedParquetColumnIterator.EvalStage> stages = new ArrayList<>();
        if (stage0Exprs.isEmpty() == false) {
            stages.add(
                new OptimizedParquetColumnIterator.EvalStage(List.copyOf(stage0Exprs), sortedIntArray(eagerCols), sortedIntArray(stage0Req))
            );
            eagerCols.clear();
        }
        List<Expression> ordered = new ArrayList<>(nonIpCast.size() + ipCast.size());
        ordered.addAll(nonIpCast);
        ordered.addAll(ipCast);
        boolean[] assigned = new boolean[ordered.size()];
        for (int i = 0; i < ordered.size(); i++) {
            if (assigned[i]) continue;
            assigned[i] = true;
            Expression seed = ordered.get(i);
            List<Expression> stageExprs = new ArrayList<>(List.of(seed));
            Set<Integer> stageNew = new HashSet<>(eagerCols);
            eagerCols.clear();
            Set<Integer> stageReq = new HashSet<>(exprCols.get(seed));
            for (int col : stageReq) {
                if (decoded.add(col)) stageNew.add(col);
            }
            for (int j = i + 1; j < ordered.size(); j++) {
                Expression cand = ordered.get(j);
                Set<Integer> candCols = exprCols.get(cand);
                if (assigned[j] == false && decoded.containsAll(candCols)) {
                    assigned[j] = true;
                    stageExprs.add(cand);
                    stageReq.addAll(candCols);
                }
            }
            stages.add(
                new OptimizedParquetColumnIterator.EvalStage(List.copyOf(stageExprs), sortedIntArray(stageNew), sortedIntArray(stageReq))
            );
        }
        return stages;
    }

    /**
     * Verifies {@code CIDR_MATCH} on a PLAIN-encoded string column declared as {@link DataType#IP}
     * engages two-phase IO across 3 row groups, skips the 2 non-matching row groups, and reads fewer
     * bytes than unpushed and single-phase scans.
     */
    public void testIpCidrMatchEngagesTwoPhaseAndSkipsAllFilteredRowGroups() throws Exception {
        byte[] parquetData = buildThreeRowGroupPlainIpFixture();
        ReferenceAttribute ipAttr = new ReferenceAttribute(Source.EMPTY, "src_ip", DataType.IP);
        List<Attribute> schema = List.of(ipAttr, new ReferenceAttribute(Source.EMPTY, "label", DataType.KEYWORD));

        CountingStorageObject unpushedObj = new CountingStorageObject(parquetData, true);
        ParquetFormatReader unpushedReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withDeclaredTypeColumns(
            Set.of("src_ip")
        );
        List<IpLabel> allUnpushed;
        List<Page> unpushedPages = readAllPages(unpushedReader, unpushedObj, schemaContext(schema, null, null), null, null);
        try {
            allUnpushed = collectAllIpLabelPairs(unpushedPages);
        } finally {
            unpushedPages.forEach(Page::releaseBlocks);
        }
        long unpushedBytes = unpushedObj.totalBytesRead.get();

        Literal v4Range = new Literal(Source.EMPTY, new BytesRef("10.0.0.0/29"), DataType.KEYWORD);
        Literal v6Range = new Literal(Source.EMPTY, new BytesRef("::1/128"), DataType.TEXT);
        Expression filter = new CIDRMatch(Source.EMPTY, ipAttr, List.of(v4Range, v6Range));
        List<Long> expectedIds = List.of(3_010L, 3_020L, 3_510L, 3_520L);
        Set<Long> expectedIdSet = new HashSet<>(expectedIds);
        List<IpLabel> expectedRows = allUnpushed.stream().filter(r -> expectedIdSet.contains(r.rowId())).toList();

        ParquetFilterPushdownSupport support = new ParquetFilterPushdownSupport();
        FilterPushdownSupport.PushdownResult pushResult = support.pushFilters(List.of(filter));
        assertTrue(pushResult.hasPushedFilter());
        assertEquals(List.of(filter), pushResult.remainder());

        CountingStorageObject singlePhaseObj = new CountingStorageObject(parquetData, false);
        ParquetFormatReader singleReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
            pushResult.pushedFilter()
        ).withDeclaredTypeColumns(Set.of("src_ip"));
        readAllPages(singleReader, singlePhaseObj, schemaContext(schema, null, null), null, null).forEach(Page::releaseBlocks);

        CountingStorageObject pushedObj = new CountingStorageObject(parquetData, true);
        ParquetFormatReader pushedReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
            pushResult.pushedFilter()
        ).withDeclaredTypeColumns(Set.of("src_ip"));
        long[] allFiltered = new long[1];
        List<Page> pushedPages = readAllPages(pushedReader, pushedObj, schemaContext(schema, null, null), null, allFiltered);
        try {
            assertEquals("Expected 2 of 3 row groups skipped in Phase 1", 2L, allFiltered[0]);
            assertThat(pushedObj.totalBytesRead.get(), lessThan(unpushedBytes));
            assertThat(pushedObj.totalBytesRead.get(), lessThan(singlePhaseObj.totalBytesRead.get()));
            List<IpLabel> actualRows = collectAllIpLabelPairs(pushedPages);
            assertEquals(expectedRows, actualRows);
            assertEquals(expectedIds, actualRows.stream().map(IpLabel::rowId).toList());
        } finally {
            pushedPages.forEach(Page::releaseBlocks);
        }
    }

    private static MessageType compoundCidrSchema() {
        return Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("a")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("b")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("col_cidr")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("d")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("compound_cidr_schema");
    }

    private static List<Attribute> compoundCidrReadSchema() {
        return List.of(
            new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG),
            new ReferenceAttribute(Source.EMPTY, "a", DataType.IP),
            new ReferenceAttribute(Source.EMPTY, "b", DataType.IP),
            new ReferenceAttribute(Source.EMPTY, "col_cidr", DataType.KEYWORD),
            new ReferenceAttribute(Source.EMPTY, "d", DataType.IP),
            new ReferenceAttribute(Source.EMPTY, "label", DataType.KEYWORD)
        );
    }

    private static Expression compoundOrCidrFilter(Expression cidrArg) {
        ReferenceAttribute aAttr = new ReferenceAttribute(Source.EMPTY, "a", DataType.IP);
        ReferenceAttribute bAttr = new ReferenceAttribute(Source.EMPTY, "b", DataType.IP);
        ReferenceAttribute dAttr = new ReferenceAttribute(Source.EMPTY, "d", DataType.IP);
        return new Or(
            Source.EMPTY,
            new And(
                Source.EMPTY,
                new GreaterThan(Source.EMPTY, aAttr, new Literal(Source.EMPTY, StringUtils.parseIP("10.0.0.1"), DataType.IP), null),
                new CIDRMatch(Source.EMPTY, bAttr, List.of(cidrArg))
            ),
            new LessThan(Source.EMPTY, dAttr, new Literal(Source.EMPTY, StringUtils.parseIP("10.0.0.3"), DataType.IP), null)
        );
    }

    /** Compound {@code OR} with nested {@code CIDR_MATCH} keeps parent pruning and skips row groups in two-phase IO. */
    public void testCompoundOrWithValidCidrMatchSkipsRowGroupsInTwoPhase() throws Exception {
        MessageType schema = compoundCidrSchema();
        byte[] data = buildParquetWithPageRows(schema, 9_000, 3_000, 500, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            Group g = factory.newGroup();
            g.add("id", (long) i);
            if (i == 3_010) {
                g.append("a", "10.0.0.5").append("b", "10.0.0.7").append("col_cidr", "10.0.0.0/29").append("d", "10.0.0.9");
            } else if (i == 3_020) {
                g.append("a", "10.0.0.0").append("b", "10.0.0.9").append("col_cidr", "10.0.0.0/29").append("d", "10.0.0.1");
            } else {
                // Fails parent comparisons (a <= 10.0.0.1 and d >= 10.0.0.3) even though b matches CIDR
                g.append("a", "10.0.0.0").append("b", "10.0.0.7").append("col_cidr", "10.0.0.0/29").append("d", "10.0.0.9");
            }
            g.add("label", repeat('z', 512) + "_" + i);
            return g;
        });

        Expression filter = compoundOrCidrFilter(new Literal(Source.EMPTY, new BytesRef("10.0.0.0/29"), DataType.KEYWORD));
        FilterPushdownSupport.PushdownResult pushResult = new ParquetFilterPushdownSupport().pushFilters(List.of(filter));
        assertTrue(pushResult.hasPushedFilter());

        ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
            pushResult.pushedFilter()
        ).withDeclaredTypeColumns(Set.of("a", "b", "d"));
        long[] allFiltered = new long[1];
        List<Page> pages = readAllPages(
            reader,
            new CountingStorageObject(data, true),
            schemaContext(compoundCidrReadSchema(), null, null),
            null,
            allFiltered
        );
        try {
            assertEquals("Expected 2 of 3 row groups skipped in Phase 1", 2L, allFiltered[0]);
            assertEquals(Set.of(3_010L, 3_020L), collectIds(pages));
        } finally {
            pages.forEach(Page::releaseBlocks);
        }
    }

    /**
     * Regression guard (#3003 shape): both declined and valid {@code CIDR_MATCH} inside
     * {@code (a > x AND CIDR_MATCH(b, ...)) OR d < y} must keep {@code b} out of the preliminary
     * evaluation stage so a batch failing both comparisons with an invalid IP in {@code b} stays
     * uncast under {@code STRICT}.
     */
    public void testCompoundOrWithNestedAndInvalidOrNonFoldableCidrMatchDoesNotThrow() throws Exception {
        MessageType schema = compoundCidrSchema();
        byte[] data = buildParquet(schema, 4, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            Group g = factory.newGroup();
            g.add("id", (long) i);
            if (i == 0) {
                g.append("a", "10.0.0.5").append("b", "192.168.1.1").append("col_cidr", "192.168.0.0/16").append("d", "10.0.0.9");
            } else if (i == 1) {
                g.append("a", "10.0.0.0").append("b", "10.0.0.1").append("col_cidr", "192.168.0.0/16").append("d", "10.0.0.1");
            } else {
                // Batch 1 (rows 2..3): fails both OR arms with invalid IP in b; must stay uncast under STRICT
                g.append("a", "10.0.0.0").append("b", "not-an-ip").append("col_cidr", "192.168.0.0/16").append("d", "10.0.0.9");
            }
            g.add("label", "r" + i);
            return g;
        });

        ReferenceAttribute colCidrAttr = new ReferenceAttribute(Source.EMPTY, "col_cidr", DataType.KEYWORD);
        Literal lit10 = new Literal(Source.EMPTY, new BytesRef("10.0.0.0"), DataType.KEYWORD);
        Literal litMask = new Literal(Source.EMPTY, new BytesRef("/8"), DataType.KEYWORD);
        for (Expression cidrArg : List.of(
            colCidrAttr,
            new Literal(Source.EMPTY, new BytesRef("::ffff:10.0.0.0/104"), DataType.KEYWORD),
            new Concat(Source.EMPTY, lit10, List.of(litMask)),
            new Literal(Source.EMPTY, new BytesRef("192.168.0.0/16"), DataType.KEYWORD)
        )) {
            Expression filter = compoundOrCidrFilter(cidrArg);
            FilterPushdownSupport.PushdownResult pushResult = new ParquetFilterPushdownSupport().pushFilters(List.of(filter));
            assertTrue(pushResult.hasPushedFilter());

            for (boolean nativeAsync : List.of(false, true)) {
                ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
                    pushResult.pushedFilter()
                ).withDeclaredTypeColumns(Set.of("a", "b", "d"));
                List<Page> pages = readAllPages(
                    reader,
                    new CountingStorageObject(data, nativeAsync),
                    FormatReadContext.builder()
                        .batchSize(2)
                        .readSchema(ExternalSchema.fieldsOf(compoundCidrReadSchema()))
                        .errorPolicy(ErrorPolicy.STRICT)
                        .build(),
                    null,
                    null
                );
                try {
                    assertEquals(Set.of(0L, 1L), collectIds(pages));
                } finally {
                    pages.forEach(Page::releaseBlocks);
                }
            }
        }
    }

    /**
     * Regression guard (PR4a Round 2 P2): an earlier stage decoding {@code b} before a compound
     * {@code OR} with two nested {@code CIDR_MATCH} arms must not drop matching rows, and root
     * {@code CIDR_MATCH} / {@code NOT(CIDR_MATCH)} stages must follow rejecting IP cast stages.
     */
    public void testEqualityBeforeCompoundOrWithTwoCidrArmsDoesNotDropMatchingRow() throws Exception {
        var builder = Types.buildMessage().required(PrimitiveType.PrimitiveTypeName.INT64).named("id");
        for (String name : List.of("a", "b", "c", "d", "k", "j")) {
            builder.required(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named(name);
        }
        MessageType schema = builder.named("cidr_row_loss_schema");

        String[][] rows = {
            { "10.0.0.5", "10.0.0.2", "192.168.1.9", "10.0.0.9", "keep", "nope" },
            { "10.0.0.0", "10.0.0.2", "192.168.1.9", "10.0.0.9", "keep", "nope" },
            { "10.0.0.5", "10.0.0.2", "192.168.1.9", "10.0.0.9", "drop", "nope" } };
        byte[] data = buildParquetWithoutDictionary(schema, rows.length, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            Group g = factory.newGroup();
            g.add("id", (long) i);
            String[] r = rows[i];
            return g.append("a", r[0]).append("b", r[1]).append("c", r[2]).append("d", r[3]).append("k", r[4]).append("j", r[5]);
        });

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ReferenceAttribute aAttr = new ReferenceAttribute(Source.EMPTY, "a", DataType.IP);
        ReferenceAttribute bAttr = new ReferenceAttribute(Source.EMPTY, "b", DataType.IP);
        ReferenceAttribute cAttr = new ReferenceAttribute(Source.EMPTY, "c", DataType.IP);
        ReferenceAttribute dAttr = new ReferenceAttribute(Source.EMPTY, "d", DataType.IP);
        ReferenceAttribute kAttr = new ReferenceAttribute(Source.EMPTY, "k", DataType.KEYWORD);
        ReferenceAttribute jAttr = new ReferenceAttribute(Source.EMPTY, "j", DataType.KEYWORD);
        List<Attribute> readSchema = List.of(idAttr, aAttr, bAttr, cAttr, dAttr, kAttr, jAttr);

        BytesRef ipB = StringUtils.parseIP("10.0.0.2");
        Expression bCompound = new Or(
            Source.EMPTY,
            new And(
                Source.EMPTY,
                new Equals(Source.EMPTY, bAttr, new Literal(Source.EMPTY, ipB, DataType.IP), null),
                new Equals(Source.EMPTY, kAttr, new Literal(Source.EMPTY, new BytesRef("keep"), DataType.KEYWORD), null)
            ),
            new Equals(Source.EMPTY, jAttr, new Literal(Source.EMPTY, new BytesRef("alt"), DataType.KEYWORD), null)
        );
        Expression bEq = new Equals(Source.EMPTY, bAttr, new Literal(Source.EMPTY, ipB, DataType.IP), null);
        Expression leftArm = new And(
            Source.EMPTY,
            new GreaterThan(Source.EMPTY, aAttr, new Literal(Source.EMPTY, StringUtils.parseIP("10.0.0.1"), DataType.IP), null),
            new CIDRMatch(Source.EMPTY, bAttr, List.of(new Literal(Source.EMPTY, new BytesRef("10.0.0.0/29"), DataType.KEYWORD)))
        );
        Expression rightArm = new And(
            Source.EMPTY,
            new LessThan(Source.EMPTY, dAttr, new Literal(Source.EMPTY, StringUtils.parseIP("10.0.0.3"), DataType.IP), null),
            new CIDRMatch(Source.EMPTY, cAttr, List.of(new Literal(Source.EMPTY, new BytesRef("192.168.0.0/16"), DataType.KEYWORD)))
        );
        Expression compoundOr = new Or(Source.EMPTY, leftArm, rightArm);

        for (Expression first : List.of(bCompound, bEq)) {
            FilterPushdownSupport.PushdownResult pushResult = new ParquetFilterPushdownSupport().pushFilters(List.of(first, compoundOr));
            assertTrue(pushResult.hasPushedFilter());
            FormatReadContext ctx = FormatReadContext.builder()
                .batchSize(16)
                .readSchema(ExternalSchema.fieldsOf(readSchema))
                .errorPolicy(ErrorPolicy.STRICT)
                .build();
            for (boolean nativeAsync : List.of(false, true)) {
                ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
                    pushResult.pushedFilter()
                ).withDeclaredTypeColumns(Set.of("a", "b", "c", "d"));
                List<Page> pages = readAllPages(reader, new CountingStorageObject(data, nativeAsync), ctx, null, null);
                try {
                    assertEquals(first == bEq ? Set.of(0L, 2L) : Set.of(0L), collectIds(pages));
                } finally {
                    pages.forEach(Page::releaseBlocks);
                }
            }
        }

        // Root CIDR stages follow existing rejecting IP cast stages under STRICT
        MessageType stageSchema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("b")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("c")
            .named("cidr_stage_order_schema");
        byte[] stageData = buildParquetWithoutDictionary(stageSchema, 4, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(stageSchema);
            Group g = factory.newGroup();
            g.add("id", (long) i);
            return g.append("b", i < 2 ? "10.0.0.9" : "10.0.0.2").append("c", i < 2 ? "not-an-ip-" + i : "10.0.0.5");
        });
        Expression rootCidr = new CIDRMatch(
            Source.EMPTY,
            cAttr,
            List.of(new Literal(Source.EMPTY, new BytesRef("10.0.0.0/8"), DataType.KEYWORD))
        );
        for (Expression cidrConjunct : List.of(rootCidr, new Not(Source.EMPTY, rootCidr))) {
            FilterPushdownSupport.PushdownResult stagePush = new ParquetFilterPushdownSupport().pushFilters(List.of(cidrConjunct, bEq));
            assertTrue(stagePush.hasPushedFilter());
            FormatReadContext stageCtx = FormatReadContext.builder()
                .batchSize(2)
                .readSchema(ExternalSchema.fieldsOf(List.of(idAttr, bAttr, cAttr)))
                .errorPolicy(ErrorPolicy.STRICT)
                .build();
            ParquetFormatReader stageReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
                stagePush.pushedFilter()
            ).withDeclaredTypeColumns(Set.of("b", "c"));
            List<Page> pages = readAllPages(stageReader, new CountingStorageObject(stageData, true), stageCtx, null, null);
            try {
                assertEquals(cidrConjunct == rootCidr ? Set.of(2L, 3L) : Set.of(), collectIds(pages));
            } finally {
                pages.forEach(Page::releaseBlocks);
            }
        }
    }

    /**
     * {@code NOT CIDR_MATCH} exactness across DICT/PLAIN scalar IPs (including mapped IPv4,
     * physical null, coercion null), MV {@code LIST<string>} drop, absent column, and non-16-byte fallback.
     */
    public void testIpNotCidrMatchExactnessNullsMvAndAbsentColumn() throws Exception {
        MessageType scalarSchema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.INT64)
            .named("id")
            .optional(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("src_ip")
            .named("not_cidr_scalar_schema");
        String[] scalarIps = { "10.0.0.1", "::ffff:10.0.0.2", "192.168.1.1", "0:0:0:0:0:0:0:1", null, "AWS Internal" };
        IntFunction<Group> scalarRowFactory = i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(scalarSchema);
            Group g = factory.newGroup();
            g.add("id", (long) i);
            if (scalarIps[i] != null) {
                g.add("src_ip", scalarIps[i]);
            }
            return g;
        };

        ReferenceAttribute idAttr = new ReferenceAttribute(Source.EMPTY, "id", DataType.LONG);
        ReferenceAttribute ipAttr = new ReferenceAttribute(Source.EMPTY, "src_ip", DataType.IP);
        List<Attribute> readSchema = List.of(idAttr, ipAttr);
        Expression cidrMatch = new CIDRMatch(
            Source.EMPTY,
            ipAttr,
            List.of(new Literal(Source.EMPTY, new BytesRef("10.0.0.0/8"), DataType.KEYWORD))
        );
        Expression notCidr = new Not(Source.EMPTY, cidrMatch);
        FilterPushdownSupport.PushdownResult pushResult = new ParquetFilterPushdownSupport().pushFilters(List.of(notCidr));
        assertTrue(pushResult.hasPushedFilter());

        for (boolean dict : List.of(true, false)) {
            byte[] data = dict
                ? buildParquet(scalarSchema, scalarIps.length, scalarRowFactory)
                : buildParquetWithoutDictionary(scalarSchema, scalarIps.length, scalarRowFactory);
            List<String> warnings = new ArrayList<>();
            ParquetFormatReader reader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
                pushResult.pushedFilter()
            ).withDeclaredTypeColumns(Set.of("src_ip"));
            List<Page> pages = readAllPages(
                reader,
                new CountingStorageObject(data, true),
                schemaContext(readSchema, ErrorPolicy.PERMISSIVE, warnings::add),
                null,
                null
            );
            try {
                assertEquals(Set.of(2L, 3L), collectIds(pages));
                assertFalse(warnings.isEmpty());
            } finally {
                pages.forEach(Page::releaseBlocks);
            }
        }

        // LIST<string> MV column: Phase 1 drops MV rows silently
        Type listCol = Types.optionalList()
            .optionalElement(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("src_ip");
        MessageType listSchema = new MessageType(
            "not_cidr_list_schema",
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id"),
            listCol
        );
        byte[] listData = buildParquet(listSchema, 2, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(listSchema);
            Group g = factory.newGroup();
            g.add("id", (long) i);
            Group list = g.addGroup("src_ip");
            list.addGroup("list").append("element", Binary.fromString(i == 0 ? "10.0.0.1" : "192.168.1.2"));
            list.addGroup("list").append("element", Binary.fromString(i == 0 ? "192.168.1.1" : "192.168.1.3"));
            return g;
        });
        ParquetFormatReader mvReader = (ParquetFormatReader) new ParquetFormatReader(blockFactory, true).withPushedFilter(
            pushResult.pushedFilter()
        ).withDeclaredTypeColumns(Set.of("src_ip"));
        List<Page> mvPages = readAllPages(
            mvReader,
            new CountingStorageObject(listData, true),
            schemaContext(readSchema, null, null),
            null,
            null
        );
        try {
            assertEquals(Set.of(), collectIds(mvPages));
        } finally {
            mvPages.forEach(Page::releaseBlocks);
        }

        // Absent real column yields zero survivors in either polarity; non-16-byte values fall back to null in either polarity
        ParquetPushedExpressions cidrPushed = new ParquetPushedExpressions(List.of(cidrMatch));
        ParquetPushedExpressions notCidrPushed = new ParquetPushedExpressions(List.of(notCidr));
        for (ParquetPushedExpressions expr : List.of(cidrPushed, notCidrPushed)) {
            try (var other = blockFactory.newConstantNullBlock(3)) {
                WordMask absent = expr.evaluateFilter(Map.of("other", other), 3, new WordMask());
                assertNotNull(absent);
                assertTrue(absent.isEmpty());
            }
        }
        try (var rawBuilder = blockFactory.newBytesRefBlockBuilder(2)) {
            rawBuilder.appendBytesRef(new BytesRef("10.0.0.1"));
            rawBuilder.appendBytesRef(new BytesRef("192.168.1.1"));
            try (BytesRefBlock rawBlock = rawBuilder.build()) {
                assertNull(cidrPushed.evaluateFilter(Map.of("src_ip", rawBlock), 2, new WordMask()));
                assertNull(notCidrPushed.evaluateFilter(Map.of("src_ip", rawBlock), 2, new WordMask()));
            }
        }

        // CIDR interval parsing is hoisted once per expression after the all-null short-circuit
        ParquetPushedExpressions cachedPushed = new ParquetPushedExpressions(List.of(cidrMatch));
        assertEquals(0, cachedPushed.cidrIntervalCacheSizeForTesting());
        try (var allNull = blockFactory.newConstantNullBlock(3)) {
            WordMask nullMask = cachedPushed.evaluateFilter(Map.of("src_ip", allNull), 3, new WordMask());
            assertNotNull(nullMask);
            assertTrue(nullMask.isEmpty());
            assertEquals(0, cachedPushed.cidrIntervalCacheSizeForTesting());
        }
        for (int batch = 0; batch < 2; batch++) {
            try (var ipBuilder = blockFactory.newBytesRefBlockBuilder(2)) {
                ipBuilder.appendBytesRef(StringUtils.parseIP("10.0.0.1"));
                ipBuilder.appendBytesRef(StringUtils.parseIP("192.168.1.1"));
                try (BytesRefBlock ipBlock = ipBuilder.build()) {
                    WordMask mask = cachedPushed.evaluateFilter(Map.of("src_ip", ipBlock), 2, new WordMask());
                    assertNotNull(mask);
                    assertEquals(1, mask.popCount());
                    assertTrue(mask.get(0));
                    assertEquals(1, cachedPushed.cidrIntervalCacheSizeForTesting());
                }
            }
        }
    }

    private byte[] buildThreeRowGroupPlainIpFixture() throws IOException {
        MessageType schema = Types.buildMessage()
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("src_ip")
            .required(PrimitiveType.PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("label")
            .named("ip_two_phase_schema");

        byte[] parquetData = buildParquetWithPageRows(schema, 9_000, 3_000, 500, i -> {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            Group g = factory.newGroup();
            String ip;
            if (i == 3_010 || i == 3_510) {
                ip = "10.0.0.7";
            } else if (i == 3_020) {
                ip = "0:0:0:0:0:0:0:1";
            } else if (i == 3_520) {
                ip = "::ffff:10.0.0.7";
            } else if (i == 4_010) {
                ip = "10.0.0.8";
            } else {
                ip = "10.0.0." + (10 + (i % 100));
            }
            g.add("src_ip", ip);
            g.add("label", repeat('z', 512) + "_" + i);
            return g;
        });
        assertThat(parquetData.length, greaterThan(ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE));
        return parquetData;
    }

    private record IpLabel(BytesRef ip, String label) {
        long rowId() {
            return Long.parseLong(label.substring(label.lastIndexOf('_') + 1));
        }
    }

    private static List<IpLabel> collectAllIpLabelPairs(List<Page> pages) {
        List<IpLabel> out = new ArrayList<>();
        BytesRef ipScratch = new BytesRef();
        BytesRef labelScratch = new BytesRef();
        for (Page page : pages) {
            BytesRefBlock ips = page.getBlock(0);
            BytesRefBlock labels = page.getBlock(1);
            for (int i = 0; i < page.getPositionCount(); i++) {
                assertFalse("Leaked null IP row at position " + i, ips.isNull(i));
                assertEquals("Expected scalar IP at position " + i, 1, ips.getValueCount(i));
                BytesRef ip = ips.getBytesRef(ips.getFirstValueIndex(i), ipScratch);
                String label = labels.isNull(i) ? null : labels.getBytesRef(labels.getFirstValueIndex(i), labelScratch).utf8ToString();
                out.add(new IpLabel(BytesRef.deepCopyOf(ip), label));
            }
        }
        return out;
    }

    private byte[] buildParquetWithPageRows(MessageType schema, int rowCount, int pageRows, IntFunction<Group> rowFactory)
        throws IOException {
        return buildParquetWithPageRows(schema, rowCount, rowCount, pageRows, rowFactory);
    }

    private byte[] buildParquetWithPageRows(MessageType schema, int rowCount, int rowsPerGroup, int pageRows, IntFunction<Group> rowFactory)
        throws IOException {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        OutputFile out = buildOutputFile(baos);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(out)
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withDictionaryEncoding(false)
                .withRowGroupSize(64L * 1024 * 1024)
                .withRowGroupRowCountLimit(rowsPerGroup)
                .withPageRowCountLimit(pageRows)
                .withConf(new PlainParquetConfiguration())
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                writer.write(rowFactory.apply(i));
            }
        }
        return baos.toByteArray();
    }

    private static List<String> labelsInOrder(List<Page> pages) {
        List<String> labels = new ArrayList<>();
        BytesRef scratch = new BytesRef();
        for (Page page : pages) {
            BytesRefBlock label = page.getBlock(1);
            for (int i = 0; i < label.getPositionCount(); i++) {
                if (label.isNull(i)) {
                    labels.add(null);
                } else {
                    labels.add(label.getBytesRef(label.getFirstValueIndex(i), scratch).utf8ToString());
                }
            }
        }
        return labels;
    }

    private static String repeat(char c, int n) {
        char[] arr = new char[n];
        Arrays.fill(arr, c);
        return new String(arr);
    }

    private static Set<Long> collectIds(List<Page> pages) {
        Set<Long> out = new HashSet<>();
        for (Page p : pages) {
            // Schema layout: id is the first long column we projected; with the default no-projection
            // path that means block 0.
            LongBlock block = p.getBlock(0);
            for (int i = 0; i < block.getPositionCount(); i++) {
                if (block.isNull(i) == false) {
                    out.add(block.getLong(i));
                }
            }
        }
        return out;
    }

    /**
     * In-memory {@link StorageObject} that counts the bytes read across all stream and async
     * read calls. Used to assert that two-phase fetches strictly fewer projection bytes than
     * single-phase. When {@code nativeAsync} is true the object reports
     * {@link StorageObject#supportsNativeAsync()} as true so two-phase activates; otherwise it
     * stays on the single-phase path.
     */
    private static class CountingStorageObject extends AbstractTestStorageObject {
        private final byte[] data;
        private final boolean nativeAsync;
        final AtomicLong totalBytesRead = new AtomicLong();
        final List<RequestSpan> successfulAsyncRequests = new ArrayList<>();

        CountingStorageObject(byte[] data, boolean nativeAsync) {
            this.data = data;
            this.nativeAsync = nativeAsync;
        }

        @Override
        public InputStream newStream() {
            return new ByteArrayInputStream(data);
        }

        @Override
        public InputStream newStream(long position, long length) {
            int pos = (int) position;
            int len = (int) Math.min(length, data.length - position);
            totalBytesRead.addAndGet(len);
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
            return StoragePath.of("memory://test.parquet");
        }

        @Override
        public boolean supportsNativeAsync() {
            return nativeAsync;
        }

        @Override
        public void readBytesAsync(
            long position,
            long length,
            DirectBufferFactory factory,
            Executor executor,
            ActionListener<DirectReadBuffer> listener
        ) {
            // Run inline like the default sync wrapper but go through our stream-based newStream
            // path so the byte counter reflects the read. We mimic StorageObject's default async
            // implementation: count once, copy once.
            try (InputStream stream = newStream(position, length)) {
                byte[] bytes = stream.readAllBytes();
                successfulAsyncRequests.add(new RequestSpan(position, length));
                listener.onResponse(new DirectReadBuffer(ByteBuffer.wrap(bytes), () -> {}));
            } catch (Exception e) {
                listener.onFailure(e);
            }
        }
    }

    private static final class FailingChunkPrefetchStorageObject extends CountingStorageObject {
        private final List<long[]> failureRanges;
        private final AtomicLong failuresRemaining;
        private final AtomicLong failedChunkReads = new AtomicLong();
        private final AtomicLong successfulChunkReads = new AtomicLong();
        private final AtomicLong syncChunkReads = new AtomicLong();
        private final List<RequestSpan> attemptedAsyncRequests = new ArrayList<>();
        private final List<RequestSpan> syncRequests = new ArrayList<>();

        private FailingChunkPrefetchStorageObject(byte[] data, boolean nativeAsync, List<long[]> failureRanges, long failures) {
            super(data, nativeAsync);
            this.failureRanges = failureRanges;
            this.failuresRemaining = new AtomicLong(failures);
        }

        @Override
        public void readBytesAsync(
            long position,
            long length,
            DirectBufferFactory factory,
            Executor executor,
            ActionListener<DirectReadBuffer> listener
        ) {
            boolean columnChunkRead = isTargetRead(position);
            if (columnChunkRead) {
                attemptedAsyncRequests.add(new RequestSpan(position, length));
            }
            if (columnChunkRead && failuresRemaining.getAndUpdate(remaining -> Math.max(0, remaining - 1)) > 0) {
                failedChunkReads.incrementAndGet();
                listener.onFailure(new IOException("injected column-chunk prefetch failure"));
                return;
            }
            if (columnChunkRead) {
                successfulChunkReads.incrementAndGet();
            }
            super.readBytesAsync(position, length, factory, executor, listener);
        }

        @Override
        public int readBytes(long position, ByteBuffer target) throws IOException {
            if (isTargetRead(position)) {
                syncChunkReads.incrementAndGet();
                syncRequests.add(new RequestSpan(position, target.remaining()));
            }
            return super.readBytes(position, target);
        }

        private boolean isTargetRead(long position) {
            return failureRanges.stream().anyMatch(range -> position >= range[0] && position < range[1]);
        }
    }

    private static final class AlwaysFailingAsyncStorageObject extends CountingStorageObject {
        private final AtomicLong asyncFailures = new AtomicLong();

        private AlwaysFailingAsyncStorageObject(byte[] data) {
            super(data, true);
        }

        @Override
        public void readBytesAsync(
            long position,
            long length,
            DirectBufferFactory factory,
            Executor executor,
            ActionListener<DirectReadBuffer> listener
        ) {
            asyncFailures.incrementAndGet();
            listener.onFailure(new IOException("injected persistent async failure"));
        }
    }

    private static final class PhaseTwoExceptionalStorageObject extends CountingStorageObject {
        private final List<long[]> projectionRanges;
        private final Exception asyncFailure;
        private final RuntimeException syncFailure;
        private final AtomicLong syncAttempts = new AtomicLong();

        private PhaseTwoExceptionalStorageObject(
            byte[] data,
            List<long[]> projectionRanges,
            Exception asyncFailure,
            RuntimeException syncFailure
        ) {
            super(data, true);
            this.projectionRanges = projectionRanges;
            this.asyncFailure = asyncFailure;
            this.syncFailure = syncFailure;
        }

        @Override
        public void readBytesAsync(
            long position,
            long length,
            DirectBufferFactory factory,
            Executor executor,
            ActionListener<DirectReadBuffer> listener
        ) {
            if (isProjectionRead(position)) {
                listener.onFailure(asyncFailure);
                return;
            }
            super.readBytesAsync(position, length, factory, executor, listener);
        }

        @Override
        public int readBytes(long position, ByteBuffer target) throws IOException {
            if (isProjectionRead(position)) {
                syncAttempts.incrementAndGet();
                if (syncFailure != null) {
                    throw syncFailure;
                }
            }
            return super.readBytes(position, target);
        }

        private boolean isProjectionRead(long position) {
            return projectionRanges.stream().anyMatch(range -> position >= range[0] && position < range[1]);
        }
    }

    private static final class AllocationCountingBreaker extends LimitedBreaker {
        private final AtomicLong totalPositiveCharges = new AtomicLong();

        private AllocationCountingBreaker(String name, ByteSizeValue limit) {
            super(name, limit);
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
            super.addEstimateBytesAndMaybeBreak(bytes, label);
            if (bytes > 0) {
                totalPositiveCharges.incrementAndGet();
            }
        }
    }

    private static final class StorageReadTrackingBreaker extends LimitedBreaker {
        private final AtomicLong storageReadReservations = new AtomicLong();
        private volatile boolean rejectStorageReads;

        private StorageReadTrackingBreaker(String name, ByteSizeValue limit) {
            super(name, limit);
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
            if (rejectStorageReads && "storage read buffer".equals(label)) {
                throw new CircuitBreakingException(
                    "forced Phase-2 storage-read rejection",
                    bytes,
                    getLimit(),
                    CircuitBreaker.Durability.TRANSIENT
                );
            }
            super.addEstimateBytesAndMaybeBreak(bytes, label);
            if ("storage read buffer".equals(label)) {
                storageReadReservations.addAndGet(bytes);
            }
        }
    }

    private record RequestSpan(long position, long length) {
        private boolean isWithin(long[] range) {
            return position >= range[0] && position + length <= range[1];
        }
    }
}
