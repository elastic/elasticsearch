/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.Constants;
import org.elasticsearch.Build;
import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.regex.Regex;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.ThreadCpuTimer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MapExpression;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.RLikePattern;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.WildcardPattern;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasource.csv.CsvFormatOptions;
import org.elasticsearch.xpack.esql.datasource.csv.CsvFormatReader;
import org.elasticsearch.xpack.esql.datasource.gzip.GzipDecompressionCodec;
import org.elasticsearch.xpack.esql.datasource.ndjson.NdJsonFormatReader;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.glob.ExclusionConfig;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.glob.PlanningMemory;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException.Condition;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.FrameIndex;
import org.elasticsearch.xpack.esql.datasources.spi.IndexedDecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader.SplitRange;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.RecordSplitter;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceStatistics;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;
import org.elasticsearch.xpack.esql.datasources.spi.SplitProvider;
import org.elasticsearch.xpack.esql.datasources.spi.SplittableDecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvCompare;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvContains;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvGreater;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvInRange;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvIntersects;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvLess;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.ToLower;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.RLike;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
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
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.NotEquals;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.Streaming;
import org.elasticsearch.xpack.esql.plugin.EsqlPlugin;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiPredicate;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongConsumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class FileSplitProviderTests extends ESTestCase {

    private final FileSplitProvider provider = new FileSplitProvider();

    public void testNFilesProduceNSplits() {
        StorageEntry e1 = new StorageEntry(StoragePath.of("s3://b/a.parquet"), 100, Instant.EPOCH);
        StorageEntry e2 = new StorageEntry(StoragePath.of("s3://b/b.parquet"), 200, Instant.EPOCH);
        StorageEntry e3 = new StorageEntry(StoragePath.of("s3://b/c.parquet"), 300, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(e1, e2, e3), "s3://b/*.parquet");

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals(3, splits.size());
        for (int i = 0; i < splits.size(); i++) {
            FileSplit fs = (FileSplit) splits.get(i);
            assertEquals("file", fs.sourceType());
            assertEquals(0, fs.offset());
            assertEquals(".parquet", fs.format());
        }

        assertEquals(StoragePath.of("s3://b/a.parquet"), ((FileSplit) splits.get(0)).path());
        assertEquals(100, ((FileSplit) splits.get(0)).length());
        assertEquals(StoragePath.of("s3://b/b.parquet"), ((FileSplit) splits.get(1)).path());
        assertEquals(200, ((FileSplit) splits.get(1)).length());
        assertEquals(StoragePath.of("s3://b/c.parquet"), ((FileSplit) splits.get(2)).path());
        assertEquals(300, ((FileSplit) splits.get(2)).length());
    }

    public void testFilesScannedCountsSurvivingFiles() {
        StorageEntry e1 = new StorageEntry(StoragePath.of("s3://b/a.parquet"), 100, Instant.EPOCH);
        StorageEntry e2 = new StorageEntry(StoragePath.of("s3://b/b.parquet"), 200, Instant.EPOCH);
        StorageEntry e3 = new StorageEntry(StoragePath.of("s3://b/c.parquet"), 300, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(e1, e2, e3), "s3://b/*.parquet");

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
        SplitDiscoveryResult result = provider.discoverSplits(ctx);

        // Whole-file splits: one split per file, so files_scanned matches the split count here.
        assertEquals(3, result.filesScanned());
        assertEquals(3, result.splits().size());
    }

    public void testFilesScannedExcludesPartitionPrunedFiles() {
        StoragePath path2024 = StoragePath.of("s3://b/year=2024/file.parquet");
        StoragePath path2023 = StoragePath.of("s3://b/year=2023/file.parquet");
        StorageEntry e1 = new StorageEntry(path2024, 100, Instant.EPOCH);
        StorageEntry e2 = new StorageEntry(path2023, 200, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(e1, e2), "s3://b/year=*/*.parquet");

        PartitionMetadata partitions = new PartitionMetadata(
            Map.of("year", DataType.INTEGER),
            Map.of(path2024, Map.of("year", 2024), path2023, Map.of("year", 2023))
        );

        FieldAttribute year = new FieldAttribute(
            Source.EMPTY,
            "year",
            new EsField("year", DataType.INTEGER, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        Expression filter = new Equals(Source.EMPTY, year, new Literal(Source.EMPTY, 2024, DataType.INTEGER));

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), partitions, List.of(filter));
        SplitDiscoveryResult result = provider.discoverSplits(ctx);

        // Only the year=2024 partition survives the filter, so just one file is scanned.
        assertEquals(1, result.filesScanned());
        assertEquals(1, result.splits().size());
    }

    /**
     * {@code code:integer} cannot hold {@code 2147483648}, so the virtual column is null. With
     * {@code code=account} that null must not be copied onto {@code account}: the file can still hold a non-null
     * {@code account:long}, and {@code WHERE account IS NOT NULL} has to keep it.
     */
    public void testFailedCastIdentityBindDoesNotDropIsNotNullOnTheFileColumn() {
        StoragePath path = StoragePath.of("s3://b/code=2147483648/file.parquet");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(path, 100, Instant.EPOCH)), "s3://b/code=*/*.parquet");
        Map<String, Object> partitionRow = new HashMap<>();
        partitionRow.put("code", null);
        PartitionMetadata partitions = new PartitionMetadata(Map.of("code", DataType.INTEGER), Map.of(path, partitionRow));
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = Map.of(
            path,
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("account"))), null, null)
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(
                PartitionConfig.CONFIG_PARTITIONING_DETECTION,
                "hive",
                PartitionConfig.CONFIG_PARTITION_TYPES,
                "code:integer",
                PartitionSpec.CONFIG_PARTITION_SPEC,
                "code=account"
            ),
            partitions,
            List.of(new IsNotNull(SRC, fieldAttr("account"))),
            ExternalSchema.EMPTY
        );

        SplitDiscoveryResult result = provider.discoverSplits(ctx);

        assertEquals(1, result.filesScanned());
        assertEquals(1, result.splits().size());
    }

    public void testListingHintsForQueryDropsTimestampKeepsYearIn() {
        FieldAttribute ts = new FieldAttribute(
            SRC,
            "@timestamp",
            new EsField("@timestamp", DataType.DATETIME, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        Instant start = Instant.parse("2024-06-15T00:00:00Z");
        Instant end = Instant.parse("2024-06-16T00:00:00Z");
        Expression filter = new And(
            SRC,
            new GreaterThanOrEqual(SRC, ts, new Literal(SRC, start.toEpochMilli(), DataType.DATETIME)),
            new LessThan(SRC, ts, new Literal(SRC, end.toEpochMilli(), DataType.DATETIME))
        );
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = FileSplitProvider.listingHintsForQuery(
            List.of(filter),
            Set.of(),
            Set.of("year", "month", "day"),
            PartitionSpec.parse("year(@timestamp), month(@timestamp), day(@timestamp)")
        );
        assertTrue(
            "data column @timestamp must not join the listing cache identity",
            hints.stream().noneMatch(h -> h.columnName().equals("@timestamp"))
        );
        assertEquals(
            List.of(
                PartitionFilterHintExtractor.PartitionFilterHint.specProjected(
                    "year",
                    PartitionFilterHintExtractor.Operator.IN,
                    List.of(2024)
                ),
                PartitionFilterHintExtractor.PartitionFilterHint.specProjected(
                    "month",
                    PartitionFilterHintExtractor.Operator.IN,
                    List.of(6)
                ),
                PartitionFilterHintExtractor.PartitionFilterHint.specProjected("day", PartitionFilterHintExtractor.Operator.IN, List.of(15))
            ),
            hints
        );
    }

    public void testListingHintsForQueryMvInRangeDropsTimestampKeepsYearIn() {
        FieldAttribute ts = new FieldAttribute(
            SRC,
            "@timestamp",
            new EsField("@timestamp", DataType.DATETIME, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        Instant start = Instant.parse("2024-06-15T00:00:00Z");
        Instant end = Instant.parse("2024-06-16T00:00:00Z");
        // Kibana time-picker shape: request.filter range rewrites to MV_IN_RANGE, not AND(GTE, LT).
        Expression filter = new MvInRange(
            SRC,
            ts,
            new Literal(SRC, start.toEpochMilli(), DataType.DATETIME),
            new Literal(SRC, end.toEpochMilli(), DataType.DATETIME)
        );
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = FileSplitProvider.listingHintsForQuery(
            List.of(filter),
            Set.of(),
            Set.of("year", "month", "day"),
            PartitionSpec.parse("year(@timestamp), month(@timestamp), day(@timestamp)")
        );
        assertTrue(
            "data column @timestamp must not join the listing cache identity",
            hints.stream().noneMatch(h -> h.columnName().equals("@timestamp"))
        );
        assertEquals(
            List.of(
                PartitionFilterHintExtractor.PartitionFilterHint.specProjected(
                    "year",
                    PartitionFilterHintExtractor.Operator.IN,
                    List.of(2024)
                ),
                PartitionFilterHintExtractor.PartitionFilterHint.specProjected(
                    "month",
                    PartitionFilterHintExtractor.Operator.IN,
                    List.of(6)
                ),
                PartitionFilterHintExtractor.PartitionFilterHint.specProjected(
                    "day",
                    PartitionFilterHintExtractor.Operator.IN,
                    List.of(15, 16)
                )
            ),
            hints
        );
    }

    public void testFolderRangePredicateForQueryOneSidedAndBoundedKeepsTimestampOutOfHints() {
        FieldAttribute ts = new FieldAttribute(
            SRC,
            "@timestamp",
            new EsField("@timestamp", DataType.DATETIME, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        Instant start = Instant.parse("2024-06-15T00:00:00Z");
        Instant end = Instant.parse("2024-06-16T00:00:00Z");
        PartitionSpec spec = PartitionSpec.parse("year(@timestamp), month(@timestamp), day(@timestamp)");
        Set<String> hive = Set.of("year", "month", "day");

        Expression oneSided = new GreaterThanOrEqual(SRC, ts, new Literal(SRC, start.toEpochMilli(), DataType.DATETIME));
        List<PartitionFilterHintExtractor.PartitionFilterHint> oneSidedHints = FileSplitProvider.listingHintsForQuery(
            List.of(oneSided),
            Set.of(),
            hive,
            spec
        );
        assertTrue(oneSidedHints.stream().noneMatch(h -> h.columnName().equals("@timestamp")));
        assertNotNull(FileSplitProvider.folderRangePredicateForQuery(List.of(oneSided), spec));

        Expression bounded = new And(
            SRC,
            new GreaterThanOrEqual(SRC, ts, new Literal(SRC, start.toEpochMilli(), DataType.DATETIME)),
            new LessThan(SRC, ts, new Literal(SRC, end.toEpochMilli(), DataType.DATETIME))
        );
        List<PartitionFilterHintExtractor.PartitionFilterHint> boundedHints = FileSplitProvider.listingHintsForQuery(
            List.of(bounded),
            Set.of(),
            hive,
            spec
        );
        assertTrue(boundedHints.stream().noneMatch(h -> h.columnName().equals("@timestamp")));
        assertNotNull(FileSplitProvider.folderRangePredicateForQuery(List.of(bounded), spec));

        Expression yearEq = new Equals(SRC, fieldAttr("year"), intLiteral(2024));
        assertNull("hive-key equality is not a temporal bound", FileSplitProvider.folderRangePredicateForQuery(List.of(yearEq), spec));
    }

    public void testListingHintsForQueryEmptySpecEqualsListingExtract() {
        Expression filter = new Equals(SRC, fieldAttr("year"), intLiteral(2024));
        List<Expression> filters = List.of(filter);
        Set<String> hive = Set.of("year");
        assertEquals(
            PartitionFilterHintExtractor.fromConjuncts(filters, Set.of(), hive),
            FileSplitProvider.listingHintsForQuery(filters, Set.of(), hive, PartitionSpec.EMPTY)
        );
    }

    /**
     * Empty spec never calls a non-empty {@code projectListingHints}, so RANGE must still
     * drop here: otherwise listing-cache identity includes BoundRange.toString() while
     * {@code EsqlSession} (through EMPTY.projectListingHints) does not.
     */
    public void testListingHintsForQueryEmptySpecDropsRange() {
        Expression filter = new Or(
            SRC,
            new GreaterThanOrEqual(SRC, fieldAttr("year"), intLiteral(2024)),
            new LessThanOrEqual(SRC, fieldAttr("year"), intLiteral(2020))
        );
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = FileSplitProvider.listingHintsForQuery(
            List.of(filter),
            Set.of(),
            Set.of("year"),
            PartitionSpec.EMPTY
        );
        assertTrue(hints.stream().noneMatch(h -> h.operator() == PartitionFilterHintExtractor.Operator.RANGE));
    }

    public void testListingHintsForQueryIdentityRemapKeepsHiveKey() {
        Expression filter = new Equals(SRC, keywordField("region"), Literal.keyword(SRC, "eu"));
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = FileSplitProvider.listingHintsForQuery(
            List.of(filter),
            Set.of(),
            Set.of("aws-region"),
            PartitionSpec.parse("aws-region=region")
        );
        // The hive key carries the hint, and it stays a file-column comparison.
        assertEquals(
            List.of(
                PartitionFilterHintExtractor.PartitionFilterHint.identityBind(
                    "aws-region",
                    PartitionFilterHintExtractor.Operator.EQUALS,
                    List.of("eu")
                )
            ),
            hints
        );
    }

    /**
     * The signal the coordinator relies on to swap in {@link FileList#EMPTY}: when a partition filter prunes every
     * file of a resolved, non-empty fileList, {@link FileSplitProvider} emits zero splits, reports
     * {@code filesScanned == 0}, and flags the result {@code exhaustivelyPruned} — because the files were removed by a
     * row-count-preserving filter contradiction, so a full read would emit zero rows too.
     */
    public void testAllPartitionsPrunedYieldsNoSplitsAndExhaustivePrune() {
        StoragePath path2024 = StoragePath.of("s3://b/year=2024/file.parquet");
        StoragePath path2023 = StoragePath.of("s3://b/year=2023/file.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(path2024, 100, Instant.EPOCH), new StorageEntry(path2023, 200, Instant.EPOCH)),
            "s3://b/year=*/*.parquet"
        );
        PartitionMetadata partitions = new PartitionMetadata(
            Map.of("year", DataType.INTEGER),
            Map.of(path2024, Map.of("year", 2024), path2023, Map.of("year", 2023))
        );
        // No file carries year == 1999, so every partition is pruned.
        Expression filter = new Equals(SRC, fieldAttr("year"), intLiteral(1999));

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), partitions, List.of(filter));
        SplitDiscoveryResult result = provider.discoverSplits(ctx);

        assertTrue("a zero-match partition filter must prune every file", result.splits().isEmpty());
        assertEquals("filesScanned reports survivors only, so it must be 0 when nothing survives", 0, result.filesScanned());
        assertTrue("a filter-contradiction prune of a resolved, non-empty fileList is exhaustive", result.exhaustivelyPruned());
        assertTrue("the fileList itself is still resolved and non-empty", fileList.isResolved() && fileList.fileCount() > 0);
    }

    /**
     * The other certified producer of {@code exhaustivelyPruned}: every file is dropped because a WHERE
     * conjunct references a column absent from that file (UNKNOWN → FALSE). Same coordinator signal as
     * {@link #testAllPartitionsPrunedYieldsNoSplitsAndExhaustivePrune}.
     */
    public void testAllFilesDroppedByMissingColumnFilterAreExhaustivePrune() {
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        StoragePath pathB = StoragePath.of("s3://b/b.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(pathA, 100, Instant.EPOCH), new StorageEntry(pathB, 200, Instant.EPOCH)),
            "s3://b/*.parquet"
        );
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(pathA, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("name"))), null, null));
        schemaInfo.put(pathB, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, null));
        Expression filter = new GreaterThan(SRC, fieldAttr("price"), intLiteral(100), null);
        // schemaMap is populated so the missing-column check runs; the 5-arg ctor would skip it.
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(filter),
            ExternalSchema.EMPTY
        );
        SplitDiscoveryResult result = provider.discoverSplits(ctx);

        assertTrue("a missing-column filter contradiction must prune every file", result.splits().isEmpty());
        assertEquals(0, result.filesScanned());
        assertTrue("a missing-column prune of a resolved, non-empty fileList is exhaustive", result.exhaustivelyPruned());
    }

    public void testMinMaxFilterDropsMissSplits() {
        ExternalSplit keep = splitWithRange("s3://b/keep.parquet", "age", 30, 50);
        ExternalSplit drop = splitWithRange("s3://b/drop.parquet", "age", 1, 10);
        Expression filter = new GreaterThan(SRC, fieldAttr("age"), intLiteral(20), null);
        List<ExternalSplit> kept = FileSplitProvider.dropStatsMisses(List.of(keep, drop), List.of(filter));
        assertEquals(1, kept.size());
        assertEquals(((FileSplit) keep).path(), ((FileSplit) kept.get(0)).path());
    }

    public void testMinMaxFilterKeepsOverlapAndMissingStats() {
        ExternalSplit overlap = splitWithRange("s3://b/overlap.parquet", "age", 10, 30);
        ExternalSplit noStats = new FileSplit("file", StoragePath.of("s3://b/text.csv"), 0, 50, "csv", Map.of(), Map.of());
        Expression filter = new GreaterThan(SRC, fieldAttr("age"), intLiteral(20), null);
        List<ExternalSplit> kept = FileSplitProvider.dropStatsMisses(List.of(overlap, noStats), List.of(filter));
        assertEquals(2, kept.size());
    }

    public void testMvInRangeDropsDisjointSplit() {
        ExternalSplit drop = splitWithRange("s3://b/low.parquet", "age", 1, 10);
        ExternalSplit keep = splitWithRange("s3://b/high.parquet", "age", 40, 50);
        Expression filter = new MvInRange(SRC, fieldAttr("age"), intLiteral(30), intLiteral(60));
        List<ExternalSplit> kept = FileSplitProvider.dropStatsMisses(List.of(drop, keep), List.of(filter));
        assertEquals(1, kept.size());
        assertEquals(StoragePath.of("s3://b/high.parquet"), ((FileSplit) kept.get(0)).path());
    }

    public void testMinMaxFilterKeepsOppositeSignZeroEquals() {
        ExternalSplit negZero = splitWithRange("s3://b/neg.parquet", "d", -0.0, -0.0);
        ExternalSplit one = splitWithRange("s3://b/one.parquet", "d", 1.0, 1.0);
        FieldAttribute d = new FieldAttribute(
            SRC,
            "d",
            new EsField("d", DataType.DOUBLE, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        Expression eq = new Equals(SRC, d, new Literal(SRC, 0.0, DataType.DOUBLE), null);
        List<ExternalSplit> kept = FileSplitProvider.dropStatsMisses(List.of(negZero, one), List.of(eq));
        assertEquals(1, kept.size());
        assertEquals(StoragePath.of("s3://b/neg.parquet"), ((FileSplit) kept.get(0)).path());
    }

    public void testDataColumnStatsFilterDropsPartitionConjunct() {
        StoragePath path = StoragePath.of("s3://b/year=2024/file.parquet");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(path, 100, Instant.EPOCH)), "s3://b/year=*/*.parquet");
        PartitionMetadata partitions = new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of(path, Map.of("year", 2024)));
        Expression yearEq = new Equals(SRC, fieldAttr("year"), intLiteral(2024));
        Expression ageGt = new GreaterThan(SRC, fieldAttr("age"), intLiteral(90), null);
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), partitions, List.of(yearEq, ageGt));
        List<Expression> statsFilter = FileSplitProvider.dataColumnStatsFilter(ctx);
        assertEquals(1, statsFilter.size());
        assertEquals(ageGt, statsFilter.get(0));
    }

    public void testDataColumnStatsFilterDropsMixedOr() {
        StoragePath path = StoragePath.of("s3://b/year=2024/file.parquet");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(path, 100, Instant.EPOCH)), "s3://b/year=*/*.parquet");
        PartitionMetadata partitions = new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of(path, Map.of("year", 2024)));
        Expression mixedOr = new Or(
            SRC,
            new Equals(SRC, fieldAttr("year"), intLiteral(2024)),
            new GreaterThan(SRC, fieldAttr("age"), intLiteral(90), null)
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), partitions, List.of(mixedOr));
        assertTrue(FileSplitProvider.dataColumnStatsFilter(ctx).isEmpty());
    }

    /**
     * An unresolved or already-empty fileList yields zero splits, but that is NOT an exhaustive prune: there is
     * nothing to read anyway (empty) or the listing happens at runtime (unresolved), so the coordinator must not
     * treat it as "pruned to nothing" and swap in {@link FileList#EMPTY}.
     */
    public void testEmptyOrUnresolvedFileListIsNotExhaustivePrune() {
        SplitDiscoveryContext empty = new SplitDiscoveryContext(null, FileList.EMPTY, Map.of(), PartitionMetadata.EMPTY, List.of());
        assertFalse("an already-empty fileList is not an exhaustive prune", provider.discoverSplits(empty).exhaustivelyPruned());

        SplitDiscoveryContext unresolved = new SplitDiscoveryContext(
            null,
            FileList.UNRESOLVED,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        );
        assertFalse("an unresolved fileList is not an exhaustive prune", provider.discoverSplits(unresolved).exhaustivelyPruned());
    }

    public void testFilesScannedZeroForEmptyOrUnresolved() {
        SplitDiscoveryContext empty = new SplitDiscoveryContext(null, FileList.EMPTY, Map.of(), PartitionMetadata.EMPTY, List.of());
        assertEquals(0, provider.discoverSplits(empty).filesScanned());

        SplitDiscoveryContext unresolved = new SplitDiscoveryContext(
            null,
            FileList.UNRESOLVED,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of()
        );
        assertEquals(0, provider.discoverSplits(unresolved).filesScanned());
    }

    public void testPartitionValuesAttached() {
        StoragePath path1 = StoragePath.of("s3://b/year=2024/file.parquet");
        StoragePath path2 = StoragePath.of("s3://b/year=2023/file.parquet");
        StorageEntry e1 = new StorageEntry(path1, 100, Instant.EPOCH);
        StorageEntry e2 = new StorageEntry(path2, 200, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(e1, e2), "s3://b/year=*/*.parquet");

        PartitionMetadata partitions = new PartitionMetadata(
            Map.of("year", DataType.INTEGER),
            Map.of(path1, Map.of("year", 2024), path2, Map.of("year", 2023))
        );

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), partitions, List.of());
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals(2, splits.size());
        Map<String, Object> split0Values = ((FileSplit) splits.get(0)).partitionValues();
        assertEquals(2024, split0Values.get("year"));
        assertFalse(split0Values.containsKey(FileMetadataColumns.PATH));
        assertFalse(split0Values.containsKey(FileMetadataColumns.NAME));
        assertFalse(split0Values.containsKey(FileMetadataColumns.DIRECTORY));
        assertEquals(100L, split0Values.get(FileMetadataColumns.SIZE));
        Map<String, Object> split1Values = ((FileSplit) splits.get(1)).partitionValues();
        assertEquals(2023, split1Values.get("year"));
        assertFalse(split1Values.containsKey(FileMetadataColumns.PATH));
        assertEquals(200L, split1Values.get(FileMetadataColumns.SIZE));
    }

    public void testNoPartitionMetadataStillHasFileMetadata() {
        StorageEntry e1 = new StorageEntry(StoragePath.of("s3://b/file.parquet"), 100, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(e1), "s3://b/*.parquet");

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), null, List.of());
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals(1, splits.size());
        Map<String, Object> values = ((FileSplit) splits.get(0)).partitionValues();
        assertFalse(values.containsKey(FileMetadataColumns.PATH));
        assertFalse(values.containsKey(FileMetadataColumns.NAME));
        assertFalse(values.containsKey(FileMetadataColumns.DIRECTORY));
        assertTrue(values.containsKey(FileMetadataColumns.SIZE));
        assertTrue(values.containsKey(FileMetadataColumns.MODIFIED));
        assertEquals(100L, values.get(FileMetadataColumns.SIZE));
    }

    public void testFilePathAndNameFiltersDropFilesWithoutRetainingLocation() {
        StoragePath keep = StoragePath.of("s3://b/keep.parquet");
        StoragePath drop = StoragePath.of("s3://b/drop.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(keep, 10, Instant.EPOCH), new StorageEntry(drop, 20, Instant.EPOCH)),
            "s3://b/*.parquet"
        );
        Expression pathFilter = new Equals(
            SRC,
            new ExternalMetadataAttribute(SRC, FileMetadataColumns.PATH, DataType.KEYWORD),
            new Literal(SRC, new BytesRef(keep.toString()), DataType.KEYWORD)
        );
        Set<String> locationKeys = Set.of(FileMetadataColumns.PATH, FileMetadataColumns.NAME, FileMetadataColumns.DIRECTORY);
        List<ExternalSplit> byPath = provider.discoverSplits(
            locationFilterContext(fileList, Set.of(FileMetadataColumns.PATH), locationKeys, List.of(pathFilter))
        ).splits();
        assertEquals(1, byPath.size());
        FileSplit pathSurvivor = (FileSplit) byPath.get(0);
        assertEquals(keep, pathSurvivor.path());
        assertFalse(pathSurvivor.partitionValues().containsKey(FileMetadataColumns.PATH));
        assertFalse(pathSurvivor.partitionValues().containsKey(FileMetadataColumns.NAME));
        assertFalse(pathSurvivor.partitionValues().containsKey(FileMetadataColumns.DIRECTORY));

        Expression nameFilter = new Equals(
            SRC,
            new ExternalMetadataAttribute(SRC, FileMetadataColumns.NAME, DataType.KEYWORD),
            new Literal(SRC, new BytesRef("drop.parquet"), DataType.KEYWORD)
        );
        List<ExternalSplit> byName = provider.discoverSplits(
            locationFilterContext(fileList, Set.of(FileMetadataColumns.NAME), locationKeys, List.of(nameFilter))
        ).splits();
        assertEquals(1, byName.size());
        FileSplit nameSurvivor = (FileSplit) byName.get(0);
        assertEquals(drop, nameSurvivor.path());
        assertFalse(nameSurvivor.partitionValues().containsKey(FileMetadataColumns.PATH));
        assertFalse(nameSurvivor.partitionValues().containsKey(FileMetadataColumns.NAME));
        assertFalse(nameSurvivor.partitionValues().containsKey(FileMetadataColumns.DIRECTORY));
    }

    public void testEmptyRetainSetFreezesNothingAndWholeFileLengthComesFromSplit() {
        StoragePath path = StoragePath.of("s3://b/year=2024/file.parquet");
        PartitionMetadata partitions = new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of(path, Map.of("year", 2024)));
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(path, 100, Instant.EPOCH)), "s3://b/year=*/*.parquet");
        SplitDiscoveryContext ctx = retainedContext(fileList, partitions, Set.of(), List.of());
        FileSplit split = (FileSplit) provider.discoverSplits(ctx).splits().get(0);
        assertEquals(Map.of(), split.partitionValues());
        assertEquals(100L, split.length());

        StorageObject full = mock(StorageObject.class);
        StorageProvider storage = mock(StorageProvider.class);
        when(storage.newObject(path, 100L)).thenReturn(full);
        assertSame(full, FileSplitProvider.newObjectForFile(storage, split));
        verify(storage).newObject(path, 100L);
        verify(storage, never()).newObject(path);

        StoragePath emptyPath = StoragePath.of("s3://b/empty.parquet");
        FileList emptyList = GlobExpander.fileListOf(List.of(new StorageEntry(emptyPath, 0, Instant.EPOCH)), "s3://b/empty.parquet");
        FileSplit emptySplit = (FileSplit) provider.discoverSplits(retainedContext(emptyList, PartitionMetadata.EMPTY, Set.of(), List.of()))
            .splits()
            .get(0);
        assertEquals(Map.of(), emptySplit.partitionValues());
        assertEquals(0L, emptySplit.length());
        StorageObject emptyObject = mock(StorageObject.class);
        StorageProvider emptyStorage = mock(StorageProvider.class);
        when(emptyStorage.newObject(emptyPath, 0L)).thenReturn(emptyObject);
        assertSame(emptyObject, FileSplitProvider.newObjectForFile(emptyStorage, emptySplit));
        verify(emptyStorage).newObject(emptyPath, 0L);
        verify(emptyStorage, never()).newObject(emptyPath);
    }

    public void testRetainSetKeepsOnlyNamedHiveKey() {
        StoragePath path = StoragePath.of("s3://b/year=2024/file.parquet");
        PartitionMetadata partitions = new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of(path, Map.of("year", 2024)));
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(path, 100, Instant.EPOCH)), "s3://b/year=*/*.parquet");
        FileSplit split = (FileSplit) provider.discoverSplits(retainedContext(fileList, partitions, Set.of("year"), List.of()))
            .splits()
            .get(0);
        assertEquals(Map.of("year", 2024), split.partitionValues());
    }

    public void testRetainFileSizeAndWholeFileLengthWithoutThatKey() {
        StoragePath path = StoragePath.of("s3://b/file.parquet");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(path, 100, Instant.EPOCH)), "s3://b/*.parquet");
        FileSplit split = (FileSplit) provider.discoverSplits(
            retainedContext(fileList, PartitionMetadata.EMPTY, Set.of(FileMetadataColumns.SIZE), List.of())
        ).splits().get(0);
        assertEquals(Map.of(FileMetadataColumns.SIZE, 100L), split.partitionValues());

        StoragePath bare = StoragePath.of("file:///tmp/whole.parquet");
        FileSplit whole = new FileSplit(
            "file",
            bare,
            0,
            80L,
            ".parquet",
            Map.of(FileSplitProvider.FIRST_SPLIT_KEY, "true", FileSplitProvider.LAST_SPLIT_KEY, "true"),
            Map.of()
        );
        StorageObject delegate = mock(StorageObject.class);
        StorageProvider storage = mock(StorageProvider.class);
        when(storage.newObject(bare, 80L)).thenReturn(delegate);
        assertSame(delegate, FileSplitProvider.newObjectForFile(storage, whole));
        verify(storage).newObject(bare, 80L);
        verify(storage, never()).newObject(bare);
    }

    public void testSpanSplitLengthComesFromFileLengthKeyNotViewSpan() {
        StoragePath path = StoragePath.of("file:///tmp/x.parquet");
        StorageObject delegate = mock(StorageObject.class);
        StorageProvider storage = mock(StorageProvider.class);
        when(storage.newObject(path, 2000L)).thenReturn(delegate);
        Map<String, Object> cfg = Map.of(
            FileSplitProvider.RANGE_SPLIT_KEY,
            "true",
            FileSplitProvider.FILE_LENGTH_KEY,
            Long.toString(2000L)
        );
        FileSplit split = new FileSplit("file", path, 0, 512L, ".parquet", cfg, Map.of());
        FileSplitProvider.newObjectForFile(storage, split);
        verify(storage).newObject(path, 2000L);
        verify(storage, never()).newObject(eq(path), eq(512L));
        verify(storage, never()).newObject(path);

        StoragePath macroPath = StoragePath.of("file:///tmp/x.ndjson");
        StorageObject macroDelegate = mock(StorageObject.class);
        StorageProvider macroStorage = mock(StorageProvider.class);
        when(macroStorage.newObject(macroPath, 2000L)).thenReturn(macroDelegate);
        Map<String, Object> macroCfg = Map.of(
            FileSplitProvider.RECORD_ALIGNED_MACRO_SPLIT_KEY,
            "true",
            FileSplitProvider.FIRST_SPLIT_KEY,
            "true",
            FileSplitProvider.FILE_LENGTH_KEY,
            Long.toString(2000L)
        );
        FileSplit macro = new FileSplit("file", macroPath, 0, 10L, ".ndjson", macroCfg, Map.of());
        FileSplitProvider.newObjectForFile(macroStorage, macro);
        verify(macroStorage).newObject(macroPath, 2000L);
        verify(macroStorage, never()).newObject(eq(macroPath), eq(10L));
    }

    public void testPartitionFilterStillDropsFilesWhenYearIsNotRetained() {
        StoragePath path2024 = StoragePath.of("s3://b/year=2024/file.parquet");
        StoragePath path2023 = StoragePath.of("s3://b/year=2023/file.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(path2024, 100, Instant.EPOCH), new StorageEntry(path2023, 200, Instant.EPOCH)),
            "s3://b/year=*/*.parquet"
        );
        PartitionMetadata partitions = new PartitionMetadata(
            Map.of("year", DataType.INTEGER),
            Map.of(path2024, Map.of("year", 2024), path2023, Map.of("year", 2023))
        );
        Expression filter = new Equals(SRC, fieldAttr("year"), intLiteral(2024));
        List<ExternalSplit> splits = provider.discoverSplits(retainedContext(fileList, partitions, Set.of(), List.of(filter))).splits();
        assertEquals(1, splits.size());
        FileSplit survivor = (FileSplit) splits.get(0);
        assertEquals(path2024, survivor.path());
        assertEquals(Map.of(), survivor.partitionValues());
    }

    public void testEmptyFileListProducesNoSplits() {
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, FileList.EMPTY, Map.of(), PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();
        assertTrue(splits.isEmpty());
    }

    public void testUnresolvedFileListProducesNoSplits() {
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, FileList.UNRESOLVED, Map.of(), PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();
        assertTrue(splits.isEmpty());
    }

    public void testConfigPassedThrough() {
        StorageEntry e1 = new StorageEntry(StoragePath.of("s3://b/file.parquet"), 100, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(e1), "s3://b/*.parquet");
        Map<String, Object> config = Map.of("endpoint", "https://s3.example.com");

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, config, PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals(1, splits.size());
        Map<String, Object> splitConfig = ((FileSplit) splits.get(0)).config();
        // Every caller-supplied entry reaches the split untouched. The split config is a superset, not a
        // copy: the provider also stamps this split's position in its file (here, a whole-file split, so
        // both first and last), which readers need for the record-boundary protocol.
        assertEquals("https://s3.example.com", splitConfig.get("endpoint"));
        assertEquals("true", splitConfig.get(FileSplitProvider.FIRST_SPLIT_KEY));
        assertEquals("true", splitConfig.get(FileSplitProvider.LAST_SPLIT_KEY));
    }

    public void testSingleSplitProvider() {
        List<ExternalSplit> splits = SplitProvider.SINGLE.discoverSplits(
            new SplitDiscoveryContext(null, FileList.EMPTY, Map.of(), null, List.of())
        ).splits();
        assertTrue(splits.isEmpty());
    }

    public void testFormatExtraction() {
        StorageEntry csv = new StorageEntry(StoragePath.of("s3://b/data.csv"), 50, Instant.EPOCH);
        StorageEntry noExt = new StorageEntry(StoragePath.of("s3://b/data"), 50, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(csv, noExt), "s3://b/*");

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals(2, splits.size());
        assertEquals(".csv", ((FileSplit) splits.get(0)).format());
        assertNull(((FileSplit) splits.get(1)).format());
    }

    // -- L1 partition pruning with full Expression evaluation --

    public void testEqualsFilterPrunesNonMatchingPartitions() {
        StoragePath path2024 = StoragePath.of("s3://b/year=2024/file.parquet");
        StoragePath path2023 = StoragePath.of("s3://b/year=2023/file.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(path2024, 100, Instant.EPOCH), new StorageEntry(path2023, 200, Instant.EPOCH)),
            "s3://b/year=*/*.parquet"
        );
        PartitionMetadata partitions = new PartitionMetadata(
            Map.of("year", DataType.INTEGER),
            Map.of(path2024, Map.of("year", 2024), path2023, Map.of("year", 2023))
        );

        Expression filter = new Equals(SRC, fieldAttr("year"), intLiteral(2024));
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), partitions, List.of(filter));
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals(1, splits.size());
        assertEquals(path2024, ((FileSplit) splits.get(0)).path());
    }

    public void testGreaterThanOrEqualFilterPrunes() {
        StoragePath path2024 = StoragePath.of("s3://b/year=2024/file.parquet");
        StoragePath path2020 = StoragePath.of("s3://b/year=2020/file.parquet");
        StoragePath path2023 = StoragePath.of("s3://b/year=2023/file.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(
                new StorageEntry(path2024, 100, Instant.EPOCH),
                new StorageEntry(path2020, 100, Instant.EPOCH),
                new StorageEntry(path2023, 100, Instant.EPOCH)
            ),
            "s3://b/year=*/*.parquet"
        );
        PartitionMetadata partitions = new PartitionMetadata(
            Map.of("year", DataType.INTEGER),
            Map.of(path2024, Map.of("year", 2024), path2020, Map.of("year", 2020), path2023, Map.of("year", 2023))
        );

        Expression filter = new GreaterThanOrEqual(SRC, fieldAttr("year"), intLiteral(2023), null);
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), partitions, List.of(filter));
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals(2, splits.size());
        assertEquals(path2024, ((FileSplit) splits.get(0)).path());
        assertEquals(path2023, ((FileSplit) splits.get(1)).path());
    }

    public void testLessThanFilterPrunes() {
        StoragePath path2024 = StoragePath.of("s3://b/year=2024/file.parquet");
        StoragePath path2020 = StoragePath.of("s3://b/year=2020/file.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(path2024, 100, Instant.EPOCH), new StorageEntry(path2020, 100, Instant.EPOCH)),
            "s3://b/year=*/*.parquet"
        );
        PartitionMetadata partitions = new PartitionMetadata(
            Map.of("year", DataType.INTEGER),
            Map.of(path2024, Map.of("year", 2024), path2020, Map.of("year", 2020))
        );

        Expression filter = new LessThan(SRC, fieldAttr("year"), intLiteral(2023), null);
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), partitions, List.of(filter));
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals(1, splits.size());
        assertEquals(path2020, ((FileSplit) splits.get(0)).path());
    }

    public void testNotEqualsFilterPrunes() {
        StoragePath path2024 = StoragePath.of("s3://b/year=2024/file.parquet");
        StoragePath path2023 = StoragePath.of("s3://b/year=2023/file.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(path2024, 100, Instant.EPOCH), new StorageEntry(path2023, 200, Instant.EPOCH)),
            "s3://b/year=*/*.parquet"
        );
        PartitionMetadata partitions = new PartitionMetadata(
            Map.of("year", DataType.INTEGER),
            Map.of(path2024, Map.of("year", 2024), path2023, Map.of("year", 2023))
        );

        Expression filter = new NotEquals(SRC, fieldAttr("year"), intLiteral(2024), null);
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), partitions, List.of(filter));
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals(1, splits.size());
        assertEquals(path2023, ((FileSplit) splits.get(0)).path());
    }

    public void testInFilterPrunes() {
        StoragePath path2024 = StoragePath.of("s3://b/year=2024/file.parquet");
        StoragePath path2023 = StoragePath.of("s3://b/year=2023/file.parquet");
        StoragePath path2020 = StoragePath.of("s3://b/year=2020/file.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(
                new StorageEntry(path2024, 100, Instant.EPOCH),
                new StorageEntry(path2023, 100, Instant.EPOCH),
                new StorageEntry(path2020, 100, Instant.EPOCH)
            ),
            "s3://b/year=*/*.parquet"
        );
        PartitionMetadata partitions = new PartitionMetadata(
            Map.of("year", DataType.INTEGER),
            Map.of(path2024, Map.of("year", 2024), path2023, Map.of("year", 2023), path2020, Map.of("year", 2020))
        );

        Expression filter = new In(SRC, fieldAttr("year"), List.of(intLiteral(2023), intLiteral(2024)));
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), partitions, List.of(filter));
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals(2, splits.size());
    }

    public void testCombinedFiltersYearAndMonth() {
        StoragePath pathA = StoragePath.of("s3://b/year=2024/month=6/file.parquet");
        StoragePath pathB = StoragePath.of("s3://b/year=2024/month=1/file.parquet");
        StoragePath pathC = StoragePath.of("s3://b/year=2023/month=6/file.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(
                new StorageEntry(pathA, 100, Instant.EPOCH),
                new StorageEntry(pathB, 100, Instant.EPOCH),
                new StorageEntry(pathC, 100, Instant.EPOCH)
            ),
            "s3://b/year=*/month=*/*.parquet"
        );
        PartitionMetadata partitions = new PartitionMetadata(
            Map.of("year", DataType.INTEGER, "month", DataType.INTEGER),
            Map.of(
                pathA,
                Map.of("year", 2024, "month", 6),
                pathB,
                Map.of("year", 2024, "month", 1),
                pathC,
                Map.of("year", 2023, "month", 6)
            )
        );

        List<Expression> filters = List.of(
            new Equals(SRC, fieldAttr("year"), intLiteral(2024)),
            new GreaterThanOrEqual(SRC, fieldAttr("month"), intLiteral(6), null)
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), partitions, filters);
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals(1, splits.size());
        assertEquals(pathA, ((FileSplit) splits.get(0)).path());
    }

    public void testNonPartitionColumnFilterDoesNotPrune() {
        StoragePath path1 = StoragePath.of("s3://b/year=2024/file.parquet");
        StoragePath path2 = StoragePath.of("s3://b/year=2023/file.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(path1, 100, Instant.EPOCH), new StorageEntry(path2, 200, Instant.EPOCH)),
            "s3://b/year=*/*.parquet"
        );
        PartitionMetadata partitions = new PartitionMetadata(
            Map.of("year", DataType.INTEGER),
            Map.of(path1, Map.of("year", 2024), path2, Map.of("year", 2023))
        );

        Expression filter = new Equals(SRC, fieldAttr("name"), new Literal(SRC, new BytesRef("test"), DataType.KEYWORD));
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), partitions, List.of(filter));
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals(2, splits.size());
    }

    public void testNoFilterHintsNoPruning() {
        StoragePath path1 = StoragePath.of("s3://b/year=2024/file.parquet");
        StoragePath path2 = StoragePath.of("s3://b/year=2023/file.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(path1, 100, Instant.EPOCH), new StorageEntry(path2, 200, Instant.EPOCH)),
            "s3://b/year=*/*.parquet"
        );
        PartitionMetadata partitions = new PartitionMetadata(
            Map.of("year", DataType.INTEGER),
            Map.of(path1, Map.of("year", 2024), path2, Map.of("year", 2023))
        );

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), partitions, List.of());
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals(2, splits.size());
    }

    // --- signed zero: the engine compares doubles with ==, under which -0.0 and 0.0 are equal ---

    public void testSignedZeroPartitionIsDecidedAsTheEngineDecidesIt() {
        Attribute d = new FieldAttribute(SRC, "d", new EsField("d", DataType.DOUBLE, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
        for (double partition : new double[] { -0.0, 0.0 }) {
            for (double zero : new double[] { 0.0, -0.0 }) {
                Literal literal = new Literal(SRC, zero, DataType.DOUBLE);
                List<Expression> filters = new ArrayList<>(signedZeroComparisons(d, literal));
                filters.add(new MvContains(SRC, d, literal));
                filters.add(new MvIntersects(SRC, d, new Literal(SRC, List.of(zero, 7.0), DataType.DOUBLE)));
                filters.add(new MvInRange(SRC, d, literal, literal));
                filters.add(new MvInRange(SRC, d, literal, new Literal(SRC, 7.0, DataType.DOUBLE)));
                filters.add(new MvInRange(SRC, d, new Literal(SRC, -7.0, DataType.DOUBLE), literal));
                filters.add(new MvGreater(SRC, d, literal));
                filters.add(new MvLess(SRC, d, literal));
                assertEveryFilterAgreesWithTheEngine(filters, "d", partition);
            }
        }
    }

    public void testZeroFileSizeIsDecidedAsTheEngineDecidesIt() {
        // _file.size is a LONG, so against a DOUBLE literal it takes the comparator's double arm too.
        Attribute size = new ExternalMetadataAttribute(SRC, FileMetadataColumns.SIZE, DataType.LONG);
        for (double zero : new double[] { 0.0, -0.0 }) {
            List<Expression> filters = signedZeroComparisons(size, new Literal(SRC, zero, DataType.DOUBLE));
            assertEveryFilterAgreesWithTheEngine(filters, FileMetadataColumns.SIZE, 0L);
        }
    }

    public void testSignedZeroInIsUnknownRatherThanContradictingTheEngine() {
        // The engine's IN tells the zeros apart with Double.compare where == does not. A confident answer for an
        // opposite-sign pair prunes matching files under IN or under NOT IN, so the split layer answers neither.
        Attribute d = new FieldAttribute(SRC, "d", new EsField("d", DataType.DOUBLE, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
        Literal seven = new Literal(SRC, 7.0, DataType.DOUBLE);
        for (double partition : new double[] { -0.0, 0.0 }) {
            for (double zero : new double[] { 0.0, -0.0 }) {
                Expression in = new In(SRC, d, List.of(new Literal(SRC, zero, DataType.DOUBLE), seven));
                for (Expression filter : List.of(in, new Not(SRC, in))) {
                    Boolean split = FileSplitProvider.evaluateFilter(filter, Map.of("d", partition));
                    String description = filter.nodeString() + " on d=" + partition;
                    if (Double.compare(partition, zero) == 0) {
                        Object engine = filter.transformUp(Attribute.class, a -> Literal.of(a, partition)).fold(FoldContext.small());
                        assertEquals("same-sign zeros are decided as the engine decides them: " + description, engine, split);
                    } else {
                        assertNull("opposite-sign zeros must stay unknown: " + description, split);
                    }
                }
            }
        }
        // An exact match elsewhere in the list still decides it, and a non-zero value is still a confident miss.
        Literal minusZero = new Literal(SRC, -0.0, DataType.DOUBLE);
        Literal zero = new Literal(SRC, 0.0, DataType.DOUBLE);
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(new In(SRC, d, List.of(zero, minusZero)), Map.of("d", -0.0)));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(new In(SRC, d, List.of(zero, seven)), Map.of("d", 1.5)));
        // A LONG _file.size of 0 is a positive zero, so a -0.0 candidate is the same opposite-sign pair.
        Attribute size = new ExternalMetadataAttribute(SRC, FileMetadataColumns.SIZE, DataType.LONG);
        assertNull(FileSplitProvider.evaluateFilter(new In(SRC, size, List.of(minusZero, seven)), Map.of(FileMetadataColumns.SIZE, 0L)));
        assertEquals(
            Boolean.TRUE,
            FileSplitProvider.evaluateFilter(new In(SRC, size, List.of(zero, seven)), Map.of(FileMetadataColumns.SIZE, 0L))
        );
    }

    /** The six binary comparisons, each with the literal on the right and on the left. */
    private static List<Expression> signedZeroComparisons(Attribute column, Literal literal) {
        return List.of(
            new Equals(SRC, column, literal),
            new NotEquals(SRC, column, literal),
            new GreaterThan(SRC, column, literal, null),
            new GreaterThanOrEqual(SRC, column, literal, null),
            new LessThan(SRC, column, literal, null),
            new LessThanOrEqual(SRC, column, literal, null),
            new Equals(SRC, literal, column),
            new NotEquals(SRC, literal, column),
            new GreaterThan(SRC, literal, column, null),
            new GreaterThanOrEqual(SRC, literal, column, null),
            new LessThan(SRC, literal, column, null),
            new LessThanOrEqual(SRC, literal, column, null)
        );
    }

    /**
     * Every filter, and its negation, must be answered by the split layer exactly as the engine answers it on a row
     * holding {@code value}. Unknown is not accepted: each of these has a definite answer, so an unknown would hide
     * the comparison from the test rather than pass it.
     */
    private static void assertEveryFilterAgreesWithTheEngine(List<Expression> filters, String column, Object value) {
        for (Expression positive : filters) {
            for (Expression filter : List.of(positive, new Not(SRC, positive))) {
                Object engine = filter.transformUp(Attribute.class, a -> Literal.of(a, value)).fold(FoldContext.small());
                assertNotNull("the engine must decide [" + filter.nodeString() + "]", engine);
                assertEquals(
                    "the split layer must answer [" + filter.nodeString() + "] on " + column + "=" + value + " as the engine does",
                    engine,
                    FileSplitProvider.evaluateFilter(filter, Map.of(column, value))
                );
            }
        }
    }

    // --- prefix / pattern prefilter on listing values (STARTS_WITH, LIKE, RLIKE) ---

    public void testStartsWithOnFileName() {
        Expression filter = new StartsWith(SRC, fileMeta(FileMetadataColumns.NAME), Literal.keyword(SRC, "a-"));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(filter, Map.of(FileMetadataColumns.NAME, new BytesRef("a-1.csv"))));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(filter, Map.of(FileMetadataColumns.NAME, new BytesRef("b-1.csv"))));
        assertNull(FileSplitProvider.evaluateFilter(filter, Map.of("year", "2024")));
    }

    public void testStartsWithOnFilePathAndDirectory() {
        Expression filter = new StartsWith(SRC, fileMeta(FileMetadataColumns.PATH), Literal.keyword(SRC, "s3://b/a"));
        assertEquals(
            Boolean.TRUE,
            FileSplitProvider.evaluateFilter(filter, Map.of(FileMetadataColumns.PATH, new BytesRef("s3://b/a-1.csv")))
        );
        assertEquals(
            Boolean.FALSE,
            FileSplitProvider.evaluateFilter(filter, Map.of(FileMetadataColumns.PATH, new BytesRef("s3://b/b-1.csv")))
        );

        Expression dirFilter = new StartsWith(SRC, fileMeta(FileMetadataColumns.DIRECTORY), Literal.keyword(SRC, "s3://b"));
        assertEquals(
            Boolean.TRUE,
            FileSplitProvider.evaluateFilter(dirFilter, Map.of(FileMetadataColumns.DIRECTORY, new BytesRef("s3://b")))
        );
        assertEquals(
            Boolean.FALSE,
            FileSplitProvider.evaluateFilter(dirFilter, Map.of(FileMetadataColumns.DIRECTORY, new BytesRef("s3://other")))
        );
    }

    public void testNotStartsWithPrunesPrefixFiles() {
        Expression filter = new Not(SRC, new StartsWith(SRC, fileMeta(FileMetadataColumns.NAME), Literal.keyword(SRC, "a-")));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(filter, Map.of(FileMetadataColumns.NAME, new BytesRef("a-1.csv"))));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(filter, Map.of(FileMetadataColumns.NAME, new BytesRef("b-1.csv"))));
    }

    public void testOrOfTwoStartsWithPrefixes() {
        Expression filter = new Or(
            SRC,
            new StartsWith(SRC, fileMeta(FileMetadataColumns.NAME), Literal.keyword(SRC, "a-")),
            new StartsWith(SRC, fileMeta(FileMetadataColumns.NAME), Literal.keyword(SRC, "b-"))
        );
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(filter, Map.of(FileMetadataColumns.NAME, new BytesRef("a-1.csv"))));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(filter, Map.of(FileMetadataColumns.NAME, new BytesRef("b-1.csv"))));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(filter, Map.of(FileMetadataColumns.NAME, new BytesRef("c-1.csv"))));
    }

    public void testWildcardLikePrefixOnFileName() {
        Expression filter = new WildcardLike(SRC, fileMeta(FileMetadataColumns.NAME), new WildcardPattern("a-*"));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(filter, Map.of(FileMetadataColumns.NAME, new BytesRef("a-1.csv"))));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(filter, Map.of(FileMetadataColumns.NAME, new BytesRef("b-1.csv"))));
    }

    public void testWildcardLikeMixedPatternRejectsNonMatchingSuffix() {
        Expression filter = new WildcardLike(SRC, fileMeta(FileMetadataColumns.NAME), new WildcardPattern("a-*z"));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(filter, Map.of(FileMetadataColumns.NAME, new BytesRef("a-1.csv"))));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(filter, Map.of(FileMetadataColumns.NAME, new BytesRef("a-1z"))));
    }

    public void testRLikeOnFileName() {
        Expression filter = new RLike(SRC, fileMeta(FileMetadataColumns.NAME), new RLikePattern("a-.*"));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(filter, Map.of(FileMetadataColumns.NAME, new BytesRef("a-1.csv"))));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(filter, Map.of(FileMetadataColumns.NAME, new BytesRef("b-1.csv"))));
    }

    public void testRLikeDotDoesNotBecomeAStringPrefixRange() {
        // RLIKE "a.c.*" matches "abcX" ('.' is any char). A GTE/LT rewrite of the literal prefix "a" would also
        // keep "a-1.csv", which this pattern must reject — proving evaluateFilter is exact, not a range.
        Expression filter = new RLike(SRC, fileMeta(FileMetadataColumns.NAME), new RLikePattern("a.c.*"));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(filter, Map.of(FileMetadataColumns.NAME, new BytesRef("abcX"))));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(filter, Map.of(FileMetadataColumns.NAME, new BytesRef("a-1.csv"))));
    }

    public void testStartsWithOnStringPartition() {
        Expression filter = new StartsWith(SRC, keywordField("year"), Literal.keyword(SRC, "20"));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(filter, Map.of("year", "2024")));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(filter, Map.of("year", "1999")));
        assertNull("integer hive year is not a string listing value", FileSplitProvider.evaluateFilter(filter, Map.of("year", 2024)));
    }

    public void testSkipIfFilterOnMissingColumn_startsWithLikeRLike() {
        assertTrue(
            "STARTS_WITH on a missing data column should skip",
            FileSplitProvider.skipIfFilterOnMissingColumns(
                List.of(new StartsWith(SRC, keywordField("status"), Literal.keyword(SRC, "a"))),
                Set.of("name")
            )
        );
        assertTrue(
            "LIKE on a missing data column should skip",
            FileSplitProvider.skipIfFilterOnMissingColumns(
                List.of(new WildcardLike(SRC, keywordField("status"), new WildcardPattern("a-*"))),
                Set.of("name")
            )
        );
        assertTrue(
            "RLIKE on a missing data column should skip",
            FileSplitProvider.skipIfFilterOnMissingColumns(
                List.of(new RLike(SRC, keywordField("status"), new RLikePattern("a-.*"))),
                Set.of("name")
            )
        );
        // Unlike Equals, the prefix need not be a literal: STARTS_WITH(null, anything) is unknown,
        // so a file missing the left column is still unread. That over-skips vs a two-column Equals.
        assertTrue(
            "STARTS_WITH on a missing column skips even when the prefix is another column",
            FileSplitProvider.skipIfFilterOnMissingColumns(
                List.of(new StartsWith(SRC, keywordField("status"), keywordField("name"))),
                Set.of("name")
            )
        );
    }

    // --- multivalue comparison functions: what the out-of-band request filter translates into ---

    public void testMvContainsPrunesNonMatchingPartition() {
        Expression filter = new MvContains(SRC, fieldAttr("year"), intLiteral(2024));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(filter, Map.of("year", 2024)));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(filter, Map.of("year", 2023)));
    }

    public void testMvIntersectsPrunesPartitionOutsideTheSet() {
        Literal set = new Literal(SRC, List.of(2023, 2024), DataType.INTEGER);
        Expression filter = new MvIntersects(SRC, fieldAttr("year"), set);
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(filter, Map.of("year", 2024)));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(filter, Map.of("year", 2022)));
    }

    public void testMvIntersectsWithNoNonNullMemberIsUnknown() {
        Literal allNull = new Literal(SRC, Arrays.asList(null, null), DataType.INTEGER);
        assertNull(FileSplitProvider.evaluateFilter(new MvIntersects(SRC, fieldAttr("year"), allNull), Map.of("year", 2024)));
    }

    public void testMvInRangePrunesPartitionOutsideTheRange() {
        // A DSL range on an integer partition column (typically year=) becomes mv_in_range, so this is file pruning
        // for a range, not only for term / terms.
        Expression filter = new MvInRange(SRC, fieldAttr("year"), intLiteral(2020), intLiteral(2022));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(filter, Map.of("year", 2021)));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(filter, Map.of("year", 2019)));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(filter, Map.of("year", 2023)));
    }

    public void testMvGreaterAndMvLessPruneTheFarSide() {
        assertEquals(
            Boolean.FALSE,
            FileSplitProvider.evaluateFilter(new MvGreater(SRC, fieldAttr("year"), intLiteral(2022)), Map.of("year", 2021))
        );
        assertEquals(
            Boolean.TRUE,
            FileSplitProvider.evaluateFilter(new MvGreater(SRC, fieldAttr("year"), intLiteral(2022)), Map.of("year", 2023))
        );
        assertEquals(
            Boolean.FALSE,
            FileSplitProvider.evaluateFilter(new MvLess(SRC, fieldAttr("year"), intLiteral(2022)), Map.of("year", 2023))
        );
        assertEquals(
            Boolean.TRUE,
            FileSplitProvider.evaluateFilter(new MvLess(SRC, fieldAttr("year"), intLiteral(2022)), Map.of("year", 2021))
        );
    }

    public void testOrderedBoundUsesItsDefaultWhenNoOptionsAreSet() {
        // mv_in_range defaults to inclusive and mv_greater / mv_less to strict, so with no options a value exactly on
        // the bound has a definite answer. This is the shape every DSL range on an integer column arrives in.
        assertEquals(
            Boolean.TRUE,
            FileSplitProvider.evaluateFilter(
                new MvInRange(SRC, fieldAttr("year"), intLiteral(2022), intLiteral(2024)),
                Map.of("year", 2022)
            )
        );
        assertEquals(
            Boolean.TRUE,
            FileSplitProvider.evaluateFilter(
                new MvInRange(SRC, fieldAttr("year"), intLiteral(2020), intLiteral(2022)),
                Map.of("year", 2022)
            )
        );
        assertEquals(
            Boolean.FALSE,
            FileSplitProvider.evaluateFilter(new MvGreater(SRC, fieldAttr("year"), intLiteral(2022)), Map.of("year", 2022))
        );
        assertEquals(
            Boolean.FALSE,
            FileSplitProvider.evaluateFilter(new MvLess(SRC, fieldAttr("year"), intLiteral(2022)), Map.of("year", 2022))
        );
    }

    public void testOrderedBoundIsUnknownWhenOptionsAreSet() {
        // Options override the default and the matcher does not parse them, so a value on the bound stays unknown —
        // and is kept. Off the bound the answer does not depend on inclusivity, so it is still definite.
        Expression includeBound = new MapExpression(
            SRC,
            List.of(Literal.keyword(SRC, MvCompare.INCLUDE_BOUND), new Literal(SRC, true, DataType.BOOLEAN))
        );
        Expression greater = new MvGreater(SRC, fieldAttr("year"), intLiteral(2022), includeBound);
        assertNull(FileSplitProvider.evaluateFilter(greater, Map.of("year", 2022)));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(greater, Map.of("year", 2023)));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(greater, Map.of("year", 2021)));
    }

    public void testNotOverDslIntegerRangePrunesThePartitionOnTheBound() {
        // must_not range year > 2024 translates (integralRange) to NOT mv_in_range(year, 2025, INT_MAX) with no
        // options. The year=2025 file sits exactly on the lower bound: every row is inside the range, so every row fails
        // the negation, and the file must be pruned. Answering unknown on the bound would keep it for nothing.
        Expression filter = new Not(SRC, new MvInRange(SRC, fieldAttr("year"), intLiteral(2025), intLiteral(Integer.MAX_VALUE)));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(filter, Map.of("year", 2025)));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(filter, Map.of("year", 2024)));
    }

    public void testNotOverStrictMvGreaterKeepsTheFileSittingOnTheBound() {
        // The reason the ordered forms read their default inclusivity rather than assuming one. NOT mv_greater(year,
        // 2022) is TRUE for every row of a year=2022 file, because the bound is strict by default: on-bound is a
        // definite FALSE, which negates to TRUE. Assuming an inclusive bound would give 2022 >= 2022 = true, negate to
        // false, and prune a file whose every row matches.
        Expression filter = new Not(SRC, new MvGreater(SRC, fieldAttr("year"), intLiteral(2022)));
        assertNotEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(filter, Map.of("year", 2022)));
        assertTrue(FileSplitProvider.matchesPartitionFilters(Map.of("year", 2022), List.of(filter)));
    }

    public void testNotOverMvContainsIsExactOnASinglePartitionValue() {
        // A partition value is single, so mv_contains is exact there and its negation prunes the equal partition.
        Expression filter = new Not(SRC, new MvContains(SRC, fieldAttr("year"), intLiteral(2024)));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(filter, Map.of("year", 2024)));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(filter, Map.of("year", 2023)));
    }

    public void testCaseInsensitiveMvContainsKeepsEveryFile() {
        // mv_contains(TO_LOWER(p), lowered) is how a case_insensitive DSL term arrives. Partition values hold the
        // original case, so it must never prune.
        FieldAttribute region = new FieldAttribute(
            SRC,
            "region",
            new EsField("region", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        Expression filter = new MvContains(SRC, new ToLower(SRC, region, TEST_CFG), new Literal(SRC, new BytesRef("eu"), DataType.KEYWORD));
        assertNull(FileSplitProvider.evaluateFilter(filter, Map.of("region", "EU")));
        assertNull(FileSplitProvider.evaluateFilter(filter, Map.of("region", "US")));
    }

    public void testMvContainsWithLiteralOnTheLeftIsUnknown() {
        // mv_contains(literal, column) asks whether the column's values are a subset of the literal's — not the
        // swapped form of mv_contains(column, literal). The matcher must not evaluate it as if it were.
        Expression filter = new MvContains(SRC, intLiteral(2024), fieldAttr("year"));
        assertNull(FileSplitProvider.evaluateFilter(filter, Map.of("year", 2023)));
    }

    public void testMvContainsOnNullPartitionValueIsUnknown() {
        Map<String, Object> nullYear = new HashMap<>();
        nullYear.put("year", null);
        assertNull(FileSplitProvider.evaluateFilter(new MvContains(SRC, fieldAttr("year"), intLiteral(2024)), nullYear));
    }

    public void testMvContainsOnNonPartitionColumnDoesNotPrune() {
        assertNull(FileSplitProvider.evaluateFilter(new MvContains(SRC, fieldAttr("status"), intLiteral(200)), Map.of("year", 2024)));
    }

    public void testMvInRangeOnAFileMetadataColumnPrunes() {
        // The matcher's value map is not partition columns alone — buildFileTasks overlays the file-metadata
        // columns, and _file.modified is a DATETIME. A request filter naming it binds when the query carries
        // METADATA _file.modified, so it reaches this arm. The value is the file's real mtime, one per file, so the
        // comparison is exact and pruning on it is correct rather than merely safe.
        Expression modified = new ExternalMetadataAttribute(SRC, FileMetadataColumns.MODIFIED, DataType.DATETIME);
        Expression filter = new MvInRange(
            SRC,
            modified,
            new Literal(SRC, 1_000L, DataType.DATETIME),
            new Literal(SRC, 2_000L, DataType.DATETIME)
        );
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(filter, Map.of(FileMetadataColumns.MODIFIED, 1_500L)));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(filter, Map.of(FileMetadataColumns.MODIFIED, 3_000L)));
    }

    /**
     * Identity bind of a date column aliases the keyword folder under the datetime name. Comparing
     * {@code Instant.toString()} (or millis) to {@code "2024-06-15"} would prune every file; kind mismatch keeps.
     */
    public void testKeywordFolderVersusDatetimeRangeIsKept() {
        FieldAttribute ts = new FieldAttribute(
            SRC,
            "@timestamp",
            new EsField("@timestamp", DataType.DATETIME, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        Expression range = new MvInRange(
            SRC,
            ts,
            Literal.dateTime(SRC, Instant.parse("2024-06-15T00:00:00Z")),
            Literal.dateTime(SRC, Instant.parse("2024-06-15T01:00:00Z"))
        );
        assertNull(FileSplitProvider.evaluateFilter(range, Map.of("@timestamp", "2024-06-15")));
        Expression gte = new GreaterThanOrEqual(SRC, ts, Literal.dateTime(SRC, Instant.parse("2024-06-15T00:00:00Z")), null);
        assertNull(FileSplitProvider.evaluateFilter(gte, Map.of("@timestamp", "2024-06-15")));
        Expression lt = new LessThan(SRC, ts, Literal.dateTime(SRC, Instant.parse("2024-06-15T01:00:00Z")), null);
        assertNull(FileSplitProvider.evaluateFilter(lt, Map.of("@timestamp", "2024-06-15")));
        Expression instantBound = new GreaterThanOrEqual(
            SRC,
            ts,
            new Literal(SRC, Instant.parse("2024-06-15T00:00:00Z"), DataType.DATETIME),
            null
        );
        assertNull(FileSplitProvider.evaluateFilter(instantBound, Map.of("@timestamp", "2024-06-15")));
        Literal dt = Literal.dateTime(SRC, Instant.parse("2024-06-15T00:00:00Z"));
        assertNull(FileSplitProvider.evaluateFilter(new Equals(SRC, ts, dt), Map.of("@timestamp", "2024-06-15")));
        assertNull(FileSplitProvider.evaluateFilter(new In(SRC, ts, List.of(dt)), Map.of("@timestamp", "2024-06-15")));
        assertNull(FileSplitProvider.evaluateFilter(new MvContains(SRC, ts, dt), Map.of("@timestamp", "2024-06-15")));
        assertNull(
            FileSplitProvider.evaluateFilter(
                new MvIntersects(SRC, ts, new Literal(SRC, List.of(Instant.parse("2024-06-15T00:00:00Z")), DataType.DATETIME)),
                Map.of("@timestamp", "2024-06-15")
            )
        );
    }

    public void testMatchesPartitionFiltersAllMatch() {
        Map<String, Object> values = Map.of("year", 2024, "month", 6);
        List<Expression> filters = List.of(
            new Equals(SRC, fieldAttr("year"), intLiteral(2024)),
            new Equals(SRC, fieldAttr("month"), intLiteral(6))
        );
        assertTrue(FileSplitProvider.matchesPartitionFilters(values, filters));
    }

    public void testMatchesPartitionFiltersOneFails() {
        Map<String, Object> values = Map.of("year", 2024, "month", 1);
        List<Expression> filters = List.of(
            new Equals(SRC, fieldAttr("year"), intLiteral(2024)),
            new Equals(SRC, fieldAttr("month"), intLiteral(6))
        );
        assertFalse(FileSplitProvider.matchesPartitionFilters(values, filters));
    }

    public void testEvaluateFilterUnknownExpressionReturnsNull() {
        assertNull(FileSplitProvider.evaluateFilter(new Literal(SRC, true, DataType.BOOLEAN), Map.of("year", 2024)));
    }

    public void testEvaluateFilterIsNullOnNullPartitionMatches() {
        Map<String, Object> values = new HashMap<>();
        values.put("lang", null);
        Expression filter = new IsNull(SRC, fieldAttr("lang"));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(filter, values));
    }

    public void testEvaluateFilterIsNullOnNonNullPartitionDoesNotMatch() {
        Expression filter = new IsNull(SRC, fieldAttr("lang"));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(filter, Map.of("lang", 3)));
    }

    public void testEvaluateFilterIsNotNullOnNullPartitionDoesNotMatch() {
        Map<String, Object> values = new HashMap<>();
        values.put("lang", null);
        Expression filter = new IsNotNull(SRC, fieldAttr("lang"));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(filter, values));
    }

    public void testEvaluateFilterIsNotNullOnNonNullPartitionMatches() {
        Expression filter = new IsNotNull(SRC, fieldAttr("lang"));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(filter, Map.of("lang", 3)));
    }

    public void testEvaluateFilterIsNullOnUnknownColumnIsNull() {
        Expression filter = new IsNull(SRC, fieldAttr("missing"));
        assertNull(FileSplitProvider.evaluateFilter(filter, Map.of("lang", 3)));
    }

    public void testEvaluateFilterInOnNullPartitionIsUnknown() {
        // lang IN (1, 2) where the partition value is null: under three-valued logic the comparison
        // is unknown, so the file must be kept (null result, not false).
        Map<String, Object> values = new HashMap<>();
        values.put("lang", null);
        Expression filter = new In(SRC, fieldAttr("lang"), List.of(intLiteral(1), intLiteral(2)));
        assertNull(FileSplitProvider.evaluateFilter(filter, values));
    }

    public void testEvaluateFilterOrPruneOnlyWhenAllBranchesFalse() {
        Expression left = new Equals(SRC, fieldAttr("lang"), intLiteral(1));
        Expression right = new Equals(SRC, fieldAttr("lang"), intLiteral(2));
        Expression or = new Or(SRC, left, right);
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(or, Map.of("lang", 1)));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(or, Map.of("lang", 3)));
    }

    public void testEvaluateFilterOrWithIsNullPrunesCorrectly() {
        Map<String, Object> nullValues = new HashMap<>();
        nullValues.put("lang", null);
        Expression or = new Or(SRC, new Equals(SRC, fieldAttr("lang"), intLiteral(1)), new IsNull(SRC, fieldAttr("lang")));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(or, nullValues));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(or, Map.of("lang", 1)));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(or, Map.of("lang", 2)));
    }

    public void testEvaluateFilterAndPrunesOnAnyFalseBranch() {
        Expression and = new And(
            SRC,
            new Equals(SRC, fieldAttr("lang"), intLiteral(1)),
            new Equals(SRC, fieldAttr("year"), intLiteral(2024))
        );
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(and, Map.of("lang", 1, "year", 2024)));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(and, Map.of("lang", 1, "year", 2023)));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(and, Map.of("lang", 2, "year", 2024)));
    }

    public void testEvaluateFilterAndWithUnknownBranchReturnsNullUnlessOtherIsFalse() {
        Expression and = new And(
            SRC,
            new Equals(SRC, fieldAttr("lang"), intLiteral(1)),
            new Equals(SRC, fieldAttr("unknown"), intLiteral(0))
        );
        assertNull(FileSplitProvider.evaluateFilter(and, Map.of("lang", 1)));
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(and, Map.of("lang", 2)));
    }

    public void testEvaluateFilterNotInvertsKnownValuesAndPropagatesNull() {
        Expression eq = new Equals(SRC, fieldAttr("lang"), intLiteral(1));
        Expression not = new Not(SRC, eq);
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(not, Map.of("lang", 1)));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(not, Map.of("lang", 2)));
        assertNull(FileSplitProvider.evaluateFilter(not, Map.of("year", 2024)));
    }

    // -- sub-file splitting --

    public void testLargeNdjsonFileIsNotByteSplitEvenWithSmallProviderTarget() {
        long targetSize = 1000;
        FileSplitProvider splitter = new FileSplitProvider(targetSize);

        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/big.ndjson"), 3500, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.ndjson");

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();

        assertEquals(1, splits.size());
        FileSplit whole = (FileSplit) splits.get(0);
        assertEquals(0, whole.offset());
        assertEquals(3500, whole.length());
    }

    public void testSmallFileIsNotSplit() {
        long targetSize = 1000;
        FileSplitProvider splitter = new FileSplitProvider(targetSize);

        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/small.csv"), 500, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.csv");

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();

        assertEquals(1, splits.size());
        FileSplit fs = (FileSplit) splits.get(0);
        assertEquals(0, fs.offset());
        assertEquals(500, fs.length());
    }

    public void testParquetFileIsNotSplit() {
        long targetSize = 100;
        FileSplitProvider splitter = new FileSplitProvider(targetSize);

        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/data.parquet"), 5000, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();

        assertEquals(1, splits.size());
        assertEquals(0, ((FileSplit) splits.get(0)).offset());
        assertEquals(5000, ((FileSplit) splits.get(0)).length());
    }

    public void testDefaultProviderDoesNotSplitSmallFile() {
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/big.csv"), 10_000_000, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.csv");

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals(1, splits.size());
        assertEquals(0, ((FileSplit) splits.get(0)).offset());
    }

    public void testDefaultProviderDoesNotByteRangeSplitLargeNdjson() {
        long fileSize = 500 * 1024 * 1024L; // 500 MB — above default split threshold
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/huge.ndjson"), fileSize, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.ndjson");

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals(
            "Without format registry and storage, NDJSON cannot discover newline boundaries and stays one split per file",
            1,
            splits.size()
        );
        FileSplit whole = (FileSplit) splits.get(0);
        assertEquals(0, whole.offset());
        assertEquals(fileSize, whole.length());
        // A whole-file split states its position explicitly: it is both the first and the last split of
        // the file. Readers run the split-boundary protocol off these flags — a non-last split drops its
        // trailing partial record because the next split re-reads those bytes — so leaving them unstamped
        // made a whole-file read discard a final record that no other split would ever read.
        assertEquals("true", whole.config().get(FileSplitProvider.FIRST_SPLIT_KEY));
        assertEquals("true", whole.config().get(FileSplitProvider.LAST_SPLIT_KEY));
    }

    public void testNewlineMacroSplitCandidateExtensionsIncludeCsvAndTsv() {
        assertTrue(FileSplitProvider.isNewlineMacroSplitCandidateExtension(".csv"));
        assertTrue(FileSplitProvider.isNewlineMacroSplitCandidateExtension(".tsv"));
        assertTrue(FileSplitProvider.isNewlineMacroSplitCandidateExtension(".ndjson"));
        assertFalse(FileSplitProvider.isNewlineMacroSplitCandidateExtension(".parquet"));
    }

    public void testNewlineAlignedNdjsonMacroSplitsAreDisjointAndMarked() throws IOException {
        assertNewlineAlignedMacroSplitsDisjointAndMarked(".ndjson", "ndjson-macro-test", "abcdefgh\n", "s3://b/*.ndjson");
    }

    public void testNewlineAlignedCsvMacroSplitsAreDisjointAndMarked() throws IOException {
        assertNewlineAlignedMacroSplitsDisjointAndMarked(".csv", "csv-macro-test", "a,b,c\n", "s3://b/*.csv");
    }

    /**
     * The budget's fourth guard, on the format that reaches it in production. A newline-delimited file large
     * enough to macro-split comes back as a plan result that is not a finished split list: its record boundaries
     * are settled later, by probing, so nothing can say yet how many rows it holds.
     * <p>
     * The fixture has to mix formats to show it. With every file deferred, giving up and simply never accumulating
     * produce the same answer - everything is planned either way - and the test proves nothing. One ndjson file
     * among parquet ones, placed before the demand would be covered, separates them: give up and all eight are
     * planned; ignore it and the parquet files cover the demand after four.
     * <p>
     * Counting a deferred file as zero would let the budget believe the demand was met and stop planning, and the
     * query would return fewer rows than it asked for.
     */
    public void testADemandGivesUpOnAUnitWhoseSplitsAreSettledLater() throws IOException {
        SegmentableFormatReader ndjson = mock(SegmentableFormatReader.class);
        when(ndjson.rowPositionStrategy()).thenReturn(PassThroughRowPositionStrategy.INSTANCE);
        when(ndjson.minimumSegmentSize()).thenReturn(1L);
        when(ndjson.formatName()).thenReturn("ndjson");
        when(ndjson.fileExtensions()).thenReturn(List.of(".ndjson"));
        // Production-shaped: a real reader's default policy is never null, and without it the budget is declined
        // for the wrong reason and this guard is never reached.
        when(ndjson.defaultErrorPolicy()).thenReturn(ErrorPolicy.STRICT);
        RecordSplitter splitter = mock(RecordSplitter.class);
        when(ndjson.recordSplitter(anyInt())).thenReturn(splitter);
        when(splitter.supportsStridedProbing()).thenReturn(true);
        // A boundary is found, so the file defers to probing rather than resolving here.
        when(splitter.findNextRecordBoundary(any())).thenReturn(64L);

        AtomicInteger opened = new AtomicInteger();
        RangeAwareFormatReader parquet = countingRowCountReader(opened, 10);
        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy("parquet", (settings, blockFactory) -> parquet, Settings.EMPTY, null);
        formatRegistry.byName("parquet");
        formatRegistry.registerLazy("ndjson", (settings, blockFactory) -> ndjson, Settings.EMPTY, null);
        formatRegistry.byName("ndjson");

        byte[] payload = new byte[4096];
        Map<String, byte[]> payloads = new HashMap<>();
        List<StorageEntry> everyFile = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            // data-1 is the deferred one, early enough that the budget still wants rows when it arrives.
            String objectName = "data-" + i + (i == 1 ? ".ndjson" : ".parquet");
            payloads.put(objectName, payload);
            everyFile.add(new StorageEntry(StoragePath.of("s3://b/" + objectName), payload.length, Instant.EPOCH));
        }
        // Stride below the file length, so the ndjson file is a macro-split candidate rather than one whole split.
        FileSplitProvider provider = new FileSplitProvider(
            1024,
            new DecompressionCodecRegistry(),
            createMultiFileStorageRegistry(payloads, null, everyFile),
            formatRegistry,
            Settings.EMPTY,
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        FileList fileList = GlobExpander.fileListOf(everyFile, "s3://b/" + "*");
        SplitDiscoveryContext context = new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(), "parquet", "s3://b/" + "*"),
            fileList,
            Map.of(),
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            ExternalSchema.EMPTY,
            null,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE,
            Set.of(),
            null,
            25,
            null
        );

        SplitDiscoveryResult result = provider.discoverSplits(context);

        Set<StoragePath> planned = new HashSet<>();
        for (ExternalSplit split : result.splits()) {
            planned.add(((FileSplit) split).path());
        }
        assertEquals("a unit whose row count is settled later abandons the budget for the whole scan", 8, planned.size());
    }

    public void testSplitProbeIoFailureIsClientError() throws IOException {
        SegmentableFormatReader mockReader = mock(SegmentableFormatReader.class);
        when(mockReader.rowPositionStrategy()).thenReturn(PassThroughRowPositionStrategy.INSTANCE);
        when(mockReader.minimumSegmentSize()).thenReturn(1L);
        RecordSplitter mockSplitter = mock(RecordSplitter.class);
        when(mockReader.recordSplitter(anyInt())).thenReturn(mockSplitter);
        when(mockSplitter.supportsStridedProbing()).thenReturn(true);
        when(mockSplitter.findNextRecordBoundary(any())).thenThrow(new IOException("injected split probe failure"));

        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy("ndjson-probe-failure", (s, bf) -> mockReader, Settings.EMPTY, null);
        formatRegistry.registerExtension(".ndjson", "ndjson-probe-failure");
        formatRegistry.byName("ndjson-probe-failure");

        byte[] payload = new byte[4096];
        FileSplitProvider splitter = new FileSplitProvider(
            1024,
            new DecompressionCodecRegistry(),
            createPayloadStorageRegistry(payload),
            formatRegistry,
            Settings.EMPTY
        );
        StoragePath path = StoragePath.of("s3://b/data.ndjson");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(path, payload.length, Instant.EPOCH)), "s3://b/*.ndjson");
        SplitDiscoveryContext context = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());

        ExternalClientException e = expectThrows(ExternalClientException.class, () -> splitter.discoverSplits(context));

        assertEquals(RestStatus.BAD_REQUEST, e.status());
        assertThat(e.getMessage(), containsString("Failed to discover splits"));
        assertThat(e.getMessage(), containsString("injected split probe failure"));
    }

    private void assertNewlineAlignedMacroSplitsDisjointAndMarked(
        String extension,
        String registryName,
        String lineContent,
        String globPattern
    ) throws IOException {
        SegmentableFormatReader mockReader = mock(SegmentableFormatReader.class);
        when(mockReader.rowPositionStrategy()).thenReturn(PassThroughRowPositionStrategy.INSTANCE);
        when(mockReader.minimumSegmentSize()).thenReturn(1024L);
        RecordSplitter mockSplitter = mock(RecordSplitter.class);
        when(mockReader.recordSplitter(anyInt())).thenReturn(mockSplitter);
        // Newline splitting is strided-safe; the mock must say so or the macro-split guard rejects it.
        when(mockSplitter.supportsStridedProbing()).thenReturn(true);
        when(mockSplitter.findNextRecordBoundary(any())).thenAnswer(invocation -> {
            InputStream in = invocation.getArgument(0);
            long consumed = 0;
            int b;
            while ((b = in.read()) >= 0) {
                consumed++;
                if (b == '\n') {
                    return consumed;
                }
            }
            return -1L;
        });

        // The payload runs several strides long, plus slack past the last offset so the final split is not a runt.
        long stride = 256 * 1024;
        StringBuilder sb = new StringBuilder();
        while (sb.length() < 4 * stride + stride / 2) {
            sb.append(lineContent);
        }
        byte[] payload = sb.toString().getBytes(StandardCharsets.UTF_8);
        long fileLength = payload.length;

        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy(registryName, (s, bf) -> mockReader, Settings.EMPTY, null);
        formatRegistry.registerExtension(extension, registryName);
        formatRegistry.byName(registryName);

        StorageProviderRegistry storageRegistry = createPayloadStorageRegistry(payload);

        FileSplitProvider splitter = new FileSplitProvider(
            stride,
            new DecompressionCodecRegistry(),
            storageRegistry,
            formatRegistry,
            Settings.EMPTY
        );

        String fileName = "lines" + extension;
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/" + fileName), fileLength, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), globPattern);

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();

        assertTrue("Expected multiple newline-aligned macro splits for " + extension, splits.size() > 1);
        long expectedOffset = 0;
        for (int i = 0; i < splits.size(); i++) {
            FileSplit fs = (FileSplit) splits.get(i);
            assertEquals("true", fs.config().get(FileSplitProvider.RECORD_ALIGNED_MACRO_SPLIT_KEY));
            assertEquals(expectedOffset, fs.offset());
            expectedOffset += fs.length();
            if (i == 0) {
                assertEquals("true", fs.config().get(FileSplitProvider.FIRST_SPLIT_KEY));
            } else {
                assertNull(fs.config().get(FileSplitProvider.FIRST_SPLIT_KEY));
            }
            if (i == splits.size() - 1) {
                assertEquals("true", fs.config().get(FileSplitProvider.LAST_SPLIT_KEY));
            } else {
                assertNull(fs.config().get(FileSplitProvider.LAST_SPLIT_KEY));
            }
        }
        assertEquals(fileLength, expectedOffset);
        verify(mockSplitter, atLeastOnce()).findNextRecordBoundary(any());
        assertSpanSplitsStampFullFileLength(splits, StoragePath.of("s3://b/" + fileName), fileLength);
    }

    // CSV's minimum segment size is a fixed 1 MiB, so files must clear ~2 MiB before macro-splitting engages.
    // Both tests use a payload above that floor so a single split proves the quoting gate, not mere smallness.
    private static final long CSV_MIN_SEGMENT_BYTES = 1024 * 1024L;

    /**
     * A probe window twice the drain threshold, which is the width at which the drain-versus-abort rule is
     * observable in both directions: a probe that scans none of it aborts, one that scans half of it drains.
     */
    private static final long FULL_WIDTH_WINDOW_BYTES = 2 * RecordBoundaryProbe.MAX_DRAIN_BYTES;

    /**
     * A probe window as wide as the record cap, so it cannot be the term that binds. Tests pass this when the
     * window under test is the one the stride and the record cap decide.
     */
    private static final long NON_BINDING_PROBE_WINDOW = SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES;

    public void testQuotedCsvMacroSplits() {
        // CSV with multiline_fields=true: a quoted field may embed newlines, so it cannot be probed at arbitrary
        // byte offsets. It is still macro-split for cross-node parallelism via the proven-probe path, which
        // proves a record start at each emitted boundary rather than assuming every newline terminates a record.
        List<ExternalSplit> splits = discoverRealDelimitedSplits(
            Map.of("multiline_fields", true),
            "quoted.csv",
            ".csv",
            CsvFormatOptions.DEFAULT,
            "a,b,c\n"
        );

        assertTrue("quoted CSV should macro-split", splits.size() > 1);
        for (ExternalSplit s : splits) {
            FileSplit fileSplit = (FileSplit) s;
            if (fileSplit.offset() == 0) {
                continue;
            }
            assertEquals("true", fileSplit.config().get(FileSplitProvider.RECORD_ALIGNED_MACRO_SPLIT_KEY));
        }
    }

    public void testNewlineSplitCsvMacroSplitsWithoutProvingBoundaries() {
        // A default .csv (multiline_fields not true) is split at plain newlines, like mode=plain,
        // so planning does not walk the file to prove record boundaries: it probes fewer times than the proven walk does
        // over the very same bytes.
        SplitDiscoveryResult quoteFree = discoverRealDelimited(
            Map.of(),
            "quote-free.csv",
            ".csv",
            CsvFormatOptions.DEFAULT,
            "a,b,c\n",
            CSV_MIN_SEGMENT_BYTES,
            TransportVersion.current(),
            DeclaredReadSpec.NONE
        );
        SplitDiscoveryResult proven = discoverRealDelimited(
            Map.of("multiline_fields", true),
            "proven.csv",
            ".csv",
            CsvFormatOptions.DEFAULT,
            "a,b,c\n",
            CSV_MIN_SEGMENT_BYTES,
            TransportVersion.current(),
            DeclaredReadSpec.NONE
        );

        assertTrue("quote-free CSV should macro-split", quoteFree.splits().size() > 1);
        for (ExternalSplit s : quoteFree.splits()) {
            assertEquals("true", ((FileSplit) s).config().get(FileSplitProvider.RECORD_ALIGNED_MACRO_SPLIT_KEY));
        }
        assertThat(
            "the strided scan must not prove boundaries by walking the file",
            quoteFree.splitDiscoveryProbes(),
            lessThan(proven.splitDiscoveryProbes())
        );
    }

    public void testPlainCsvStillMacroSplits() {
        // mode=plain turns quoting off, so every newline is an unambiguous record boundary and the file is
        // still macro-split for cross-node parallelism, exactly as before the quoting gate was added.
        List<ExternalSplit> splits = discoverRealDelimitedSplits(
            Map.of("mode", "plain"),
            "plain.csv",
            ".csv",
            CsvFormatOptions.DEFAULT,
            "a,b,c\n"
        );

        assertTrue("plain CSV should still be macro-split", splits.size() > 1);
        for (ExternalSplit s : splits) {
            assertEquals("true", ((FileSplit) s).config().get(FileSplitProvider.RECORD_ALIGNED_MACRO_SPLIT_KEY));
        }
    }

    public void testPlainTsvBaselineStillMacroSplits() {
        // TSV's baseline is mode=plain, so a default .tsv keeps quoting off and is still macro-split.
        List<ExternalSplit> splits = discoverRealDelimitedSplits(Map.of(), "plain.tsv", ".tsv", CsvFormatOptions.TSV, "a\tb\tc\n");

        assertTrue("plain TSV should still be macro-split", splits.size() > 1);
        for (ExternalSplit s : splits) {
            assertEquals("true", ((FileSplit) s).config().get(FileSplitProvider.RECORD_ALIGNED_MACRO_SPLIT_KEY));
        }
    }

    public void testEscapedModeMacroSplits() {
        // mode=escaped keeps quoting off but escaping on: a backslash-escaped raw newline is in-field content,
        // so the file cannot be probed at arbitrary offsets. It is still macro-split via the proven-probe path,
        // which proves a record start at each emitted boundary rather than assuming every newline terminates a
        // record.
        List<ExternalSplit> splits = discoverRealDelimitedSplits(
            Map.of("mode", "escaped"),
            "escaped.csv",
            ".csv",
            CsvFormatOptions.DEFAULT,
            "a,b,c\n"
        );

        assertTrue("escaped CSV should macro-split", splits.size() > 1);
        for (ExternalSplit s : splits) {
            FileSplit fileSplit = (FileSplit) s;
            if (fileSplit.offset() == 0) {
                continue;
            }
            assertEquals("true", fileSplit.config().get(FileSplitProvider.RECORD_ALIGNED_MACRO_SPLIT_KEY));
        }
    }

    public void testQuotedModeOverrideOnTsvMacroSplits() {
        // The proven-probe path keys off the config-resolved reader, not the extension: mode=quoted turns
        // quoting on for a .tsv whose baseline is plain, and the file still macro-splits through proven probing.
        List<ExternalSplit> splits = discoverRealDelimitedSplits(
            Map.of("mode", "quoted"),
            "quoted-mode.tsv",
            ".tsv",
            CsvFormatOptions.TSV,
            "a\tb\tc\n"
        );

        assertTrue("quoted-mode TSV should macro-split", splits.size() > 1);
        for (ExternalSplit s : splits) {
            FileSplit fileSplit = (FileSplit) s;
            if (fileSplit.offset() == 0) {
                continue;
            }
            assertEquals("true", fileSplit.config().get(FileSplitProvider.RECORD_ALIGNED_MACRO_SPLIT_KEY));
        }
    }

    private List<ExternalSplit> discoverRealDelimitedSplits(
        Map<String, Object> config,
        String fileName,
        String extension,
        CsvFormatOptions baselineOptions,
        String lineContent
    ) {
        return discoverRealDelimitedSplits(config, fileName, extension, baselineOptions, lineContent, CSV_MIN_SEGMENT_BYTES);
    }

    private List<ExternalSplit> discoverRealDelimitedSplits(
        Map<String, Object> config,
        String fileName,
        String extension,
        CsvFormatOptions baselineOptions,
        String lineContent,
        long targetStrideBytes
    ) {
        return discoverRealDelimited(
            config,
            fileName,
            extension,
            baselineOptions,
            lineContent,
            targetStrideBytes,
            TransportVersion.current(),
            DeclaredReadSpec.NONE
        ).splits();
    }

    private List<ExternalSplit> discoverRealDelimitedSplits(
        Map<String, Object> config,
        String fileName,
        String extension,
        CsvFormatOptions baselineOptions,
        String lineContent,
        long targetStrideBytes,
        TransportVersion minTransportVersion,
        DeclaredReadSpec declaredReadSpec
    ) {
        return discoverRealDelimited(
            config,
            fileName,
            extension,
            baselineOptions,
            lineContent,
            targetStrideBytes,
            minTransportVersion,
            declaredReadSpec
        ).splits();
    }

    private SplitDiscoveryResult discoverRealDelimited(
        Map<String, Object> config,
        String fileName,
        String extension,
        CsvFormatOptions baselineOptions,
        String lineContent,
        long targetStrideBytes,
        TransportVersion minTransportVersion,
        DeclaredReadSpec declaredReadSpec
    ) {
        StringBuilder sb = new StringBuilder();
        // ~3.5 MiB: above 2 x CSV_MIN_SEGMENT_BYTES so plain data yields several macro-splits.
        while (sb.length() < 3 * CSV_MIN_SEGMENT_BYTES + CSV_MIN_SEGMENT_BYTES / 2) {
            sb.append(lineContent);
        }
        byte[] payload = sb.toString().getBytes(StandardCharsets.UTF_8);

        String formatName = extension.substring(1);
        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy(
            formatName,
            (s, bf) -> new CsvFormatReader(bf, baselineOptions, formatName, List.of(extension)),
            Settings.EMPTY,
            null
        );
        formatRegistry.registerExtension(extension, formatName);
        formatRegistry.byName(formatName);

        StorageProviderRegistry storageRegistry = createPayloadStorageRegistry(payload);
        FileSplitProvider splitter = new FileSplitProvider(
            targetStrideBytes,
            new DecompressionCodecRegistry(),
            storageRegistry,
            formatRegistry,
            Settings.EMPTY
        );

        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/" + fileName), payload.length, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*" + extension);
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            Map.of(),
            config,
            PartitionMetadata.EMPTY,
            List.of(),
            ExternalSchema.EMPTY,
            null,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            declaredReadSpec,
            Set.of(),
            null,
            FormatReader.NO_LIMIT,
            null,
            0,
            minTransportVersion
        );
        return splitter.discoverSplits(ctx);
    }

    /**
     * While some node predates {@link FileSplitProvider#ESQL_EXTERNAL_TEXT_HEADER_EVERY_SPLIT}, a headered CSV stays
     * one whole-file split; once every node supports it, the same file splits like any other.
     */
    public void testHeaderedCsvStaysWholeFileBelowTheHeaderEverySplitVersion() {
        TransportVersion before = TransportVersionUtils.randomVersionNotSupporting(FileSplitProvider.ESQL_EXTERNAL_TEXT_HEADER_EVERY_SPLIT);
        List<ExternalSplit> below = discoverRealDelimitedSplits(
            Map.of("mode", "plain"),
            "plain.csv",
            ".csv",
            CsvFormatOptions.DEFAULT,
            "a,b,c\n",
            CSV_MIN_SEGMENT_BYTES,
            before,
            DeclaredReadSpec.NONE
        );
        assertEquals("a headered CSV is read whole below the version, got " + below, 1, below.size());
        FileSplit whole = (FileSplit) below.get(0);
        assertEquals(0L, whole.offset());
        assertNull("a whole-file split is not a macro-split", whole.config().get(FileSplitProvider.RECORD_ALIGNED_MACRO_SPLIT_KEY));

        TransportVersion atOrAbove = randomBoolean() ? FileSplitProvider.ESQL_EXTERNAL_TEXT_HEADER_EVERY_SPLIT : TransportVersion.current();
        List<ExternalSplit> at = discoverRealDelimitedSplits(
            Map.of("mode", "plain"),
            "plain.csv",
            ".csv",
            CsvFormatOptions.DEFAULT,
            "a,b,c\n",
            CSV_MIN_SEGMENT_BYTES,
            atOrAbove,
            DeclaredReadSpec.NONE
        );
        assertTrue("a headered CSV splits at the version, got " + at.size(), at.size() > 1);
    }

    /**
     * A headered CSV whose schema was declared splits exactly as an inferred one does.
     */
    public void testDeclaredHeaderedCsvMacroSplitsLikeAnInferredOne() {
        DeclaredReadSpec declared = DeclaredReadSpec.of(Map.of(), Map.of(), Set.of(), SchemaProvenance.DECLARED);
        List<ExternalSplit> declaredSplits = discoverRealDelimitedSplits(
            Map.of("mode", "plain"),
            "plain.csv",
            ".csv",
            CsvFormatOptions.DEFAULT,
            "a,b,c\n",
            CSV_MIN_SEGMENT_BYTES,
            TransportVersion.current(),
            declared
        );
        List<ExternalSplit> inferredSplits = discoverRealDelimitedSplits(
            Map.of("mode", "plain"),
            "plain.csv",
            ".csv",
            CsvFormatOptions.DEFAULT,
            "a,b,c\n",
            CSV_MIN_SEGMENT_BYTES,
            TransportVersion.current(),
            DeclaredReadSpec.NONE
        );
        assertTrue("a declared headered CSV macro-splits, got " + declaredSplits.size(), declaredSplits.size() > 1);
        assertEquals(
            inferredSplits.stream().map(s -> ((FileSplit) s).offset()).toList(),
            declaredSplits.stream().map(s -> ((FileSplit) s).offset()).toList()
        );
    }

    /** A headerless CSV has no header to deliver, so it splits whatever the cluster's version. */
    public void testHeaderlessCsvSplitsBelowTheHeaderEverySplitVersion() {
        TransportVersion before = TransportVersionUtils.randomVersionNotSupporting(FileSplitProvider.ESQL_EXTERNAL_TEXT_HEADER_EVERY_SPLIT);
        List<ExternalSplit> splits = discoverRealDelimitedSplits(
            Map.of("mode", "plain", "header_row", false),
            "headerless.csv",
            ".csv",
            CsvFormatOptions.DEFAULT,
            "a,b,c\n",
            CSV_MIN_SEGMENT_BYTES,
            before,
            DeclaredReadSpec.NONE
        );
        assertTrue("a headerless CSV splits below the version, got " + splits.size(), splits.size() > 1);
    }

    /**
     * Concurrency budgets are per node, not per file: every deferred file's boundary probes share one budget, so
     * the ceiling never multiplies by the number of files being probed. A configured concurrency of {@code 0}
     * turns permit limiting off rather than meaning "no concurrency", so it must not collapse the budget.
     */
    public void testProbeConcurrencyIsClampedToBlobStoreConcurrency() {
        assertEquals(4, probeConcurrencyFor(Settings.builder().put("esql.external.max_concurrent_requests", 4).build()));
        int ceiling = FileSplitProvider.MAX_PARALLEL_SPLIT_DISCOVERY;
        Settings atCeiling = Settings.builder().put("esql.external.max_concurrent_requests", ceiling).build();
        int blobAtCeiling = ExternalSourceSettings.blobStoreConcurrency(atCeiling);
        assertEquals(Math.min(ceiling, blobAtCeiling), probeConcurrencyFor(atCeiling));
        Settings aboveCeiling = Settings.builder().put("esql.external.max_concurrent_requests", 200).build();
        int blobAbove = ExternalSourceSettings.blobStoreConcurrency(aboveCeiling);
        int expectedProbe = blobAbove > 0
            ? Math.min(FileSplitProvider.MAX_PARALLEL_SPLIT_DISCOVERY, blobAbove)
            : FileSplitProvider.MAX_PARALLEL_SPLIT_DISCOVERY;
        assertEquals(expectedProbe, probeConcurrencyFor(aboveCeiling));
        assertEquals(
            "permit limiting disabled must not disable concurrency",
            FileSplitProvider.MAX_PARALLEL_SPLIT_DISCOVERY,
            probeConcurrencyFor(Settings.builder().put("esql.external.max_concurrent_requests", 0).build())
        );
    }

    /**
     * Production Phase-2 must return the inbound thread before N-file footer/probe IO finishes.
     * A SEARCH caller that joined the gather would be unable to serve other searches.
     */
    public void testDiscoverSplitsAsyncReturnsBeforeRangeGetsComplete() throws Exception {
        int files = 3;
        CountDownLatch started = new CountDownLatch(files);
        CountDownLatch release = new CountDownLatch(1);
        CopyOnWriteArrayList<String> getPools = new CopyOnWriteArrayList<>();
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger peak = new AtomicInteger();
        RangeAwareFormatReader delayedReader = delayedAsyncRangeReader(started, release, getPools, inFlight, peak);

        ExecutorService io = Executors.newFixedThreadPool(
            4,
            EsExecutors.daemonThreadFactory("test", EsqlPlugin.EXTERNAL_IO_THREAD_POOL_NAME)
        );
        ExecutorService search = Executors.newFixedThreadPool(1, EsExecutors.daemonThreadFactory("test", ThreadPool.Names.SEARCH));
        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        try {
            FileSplitProvider provider = rangeAwareProvider(delayedReader, io);
            SplitDiscoveryContext ctx = rangeAwareContext(files);
            search.submit(() -> provider.discoverSplitsAsync(ctx, io, future)).get(10, TimeUnit.SECONDS);
            assertTrue("GETs must start after the SEARCH caller returns", started.await(10, TimeUnit.SECONDS));
            assertFalse("discovery must not complete while GETs are blocked", future.isDone());
            for (String pool : getPools) {
                assertThat(pool, not(ThreadPool.Names.SEARCH));
                assertThat(pool, not(ThreadPool.Names.GENERIC));
                assertTrue(
                    "GET must run on esql_external_io or a non-ES thread, got [" + pool + "]",
                    pool == null || EsqlPlugin.EXTERNAL_IO_THREAD_POOL_NAME.equals(pool)
                );
            }
            release.countDown();
            SplitDiscoveryResult result = future.actionGet(30, TimeUnit.SECONDS);
            assertEquals(files, result.splits().size());
            assertThat("range GETs must fan out across files", peak.get(), greaterThan(1));
        } finally {
            release.countDown();
            io.shutdownNow();
            search.shutdownNow();
        }
    }

    public void testDiscoverSplitsAsyncUncapsNativeParquetOnS3() throws Exception {
        assertPlanningPeak("s3://b/data-", "s3://b/*", 24, 0, true, true, 24, true);
    }

    public void testDiscoverSplitsAsyncUncapsNativeParqOnS3() throws Exception {
        assertPlanningPeak("s3://b/data-", "s3://b/*", 24, 0, true, true, 24, true, ".parq");
    }

    public void testDiscoverSplitsAsyncKeepsGsNativeParquetCapped() throws Exception {
        assertPlanningPeak("gs://b/data-", "gs://b/*", 24, 0, true, false, 16, false);
    }

    public void testDiscoverSplitsAsyncKeepsFileParquetCapped() throws Exception {
        assertPlanningPeak("file:///tmp/data-", "file:///tmp/*", 24, 0, false, false, 16, false);
    }

    public void testDiscoverSplitsAsyncKeepsMixedParquetCsvCapped() throws Exception {
        assertPlanningPeak("s3://b/data-", "s3://b/*", 20, 4, true, true, 16, false);
    }

    /**
     * Planning fan-out peak while delayed range GETs are held. {@code awaitStarted} must not exceed
     * the concurrency cap or the latch never opens.
     */
    private void assertPlanningPeak(
        String pathPrefix,
        String glob,
        int parquetFiles,
        int csvFiles,
        boolean nativeAsync,
        boolean releasesExecutor,
        int awaitStarted,
        boolean expectAbovePinningCap
    ) throws Exception {
        assertPlanningPeak(
            pathPrefix,
            glob,
            parquetFiles,
            csvFiles,
            nativeAsync,
            releasesExecutor,
            awaitStarted,
            expectAbovePinningCap,
            ".parquet"
        );
    }

    private void assertPlanningPeak(
        String pathPrefix,
        String glob,
        int parquetFiles,
        int csvFiles,
        boolean nativeAsync,
        boolean releasesExecutor,
        int awaitStarted,
        boolean expectAbovePinningCap,
        String parquetSuffix
    ) throws Exception {
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 32).build();
        int concurrency = ExternalSourceSettings.blobStoreConcurrency(settings);
        if (expectAbovePinningCap) {
            assumeTrue("native Parquet s3 peak>16 needs a heap that allows more than 16 GET slots", concurrency > 16);
        }
        int waitFor = concurrency > 0 ? Math.min(awaitStarted, concurrency) : awaitStarted;
        CountDownLatch started = new CountDownLatch(waitFor);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger inFlight = new AtomicInteger();
        AtomicInteger peak = new AtomicInteger();
        RangeAwareFormatReader delayedReader = delayedAsyncRangeReader(started, release, new CopyOnWriteArrayList<>(), inFlight, peak);

        int ioThreads = 32;
        ExecutorService io = Executors.newFixedThreadPool(
            ioThreads,
            EsExecutors.daemonThreadFactory("test", EsqlPlugin.EXTERNAL_IO_THREAD_POOL_NAME)
        );
        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        try {
            FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
            formatRegistry.registerLazy("parquet", (s, bf) -> delayedReader, Settings.EMPTY, null);
            formatRegistry.registerExtension(parquetSuffix, "parquet");
            formatRegistry.byName("parquet");
            // Non-range-aware csv: mixed parquet+csv must cap because csv != parquet, not because
            // an unregistered .csv throws. Mockito is enough — planning only reads formatName().
            FormatReader csv = mock(FormatReader.class);
            when(csv.formatName()).thenReturn("csv");
            when(csv.fileExtensions()).thenReturn(List.of(".csv"));
            formatRegistry.registerLazy("csv", (s, bf) -> csv, Settings.EMPTY, null);
            formatRegistry.registerExtension(".csv", "csv");
            FileSplitProvider provider = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                new DecompressionCodecRegistry(),
                createMockStorageRegistry(nativeAsync, releasesExecutor, settings),
                formatRegistry,
                settings,
                io
            );
            List<StorageEntry> entries = new ArrayList<>(parquetFiles + csvFiles);
            for (int i = 0; i < parquetFiles; i++) {
                entries.add(new StorageEntry(StoragePath.of(pathPrefix + i + parquetSuffix), 2000, Instant.EPOCH));
            }
            for (int i = 0; i < csvFiles; i++) {
                entries.add(new StorageEntry(StoragePath.of(pathPrefix + (parquetFiles + i) + ".csv"), 2000, Instant.EPOCH));
            }
            FileList fileList = GlobExpander.fileListOf(entries, glob);
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
            provider.discoverSplitsAsync(ctx, io, future);
            assertTrue("GETs must start", started.await(10, TimeUnit.SECONDS));
            assertFalse("discovery must not complete while GETs are blocked", future.isDone());
            if (expectAbovePinningCap) {
                assertThat("native Parquet s3 planning must exceed the pinning 16", peak.get(), greaterThan(16));
            } else {
                assertThat("leftover pinning paths stay at 16", peak.get(), lessThanOrEqualTo(16));
            }
            release.countDown();
            assertEquals(parquetFiles + csvFiles, future.actionGet(30, TimeUnit.SECONDS).splits().size());
        } finally {
            release.countDown();
            io.shutdownNow();
        }
    }

    /**
     * {@code file://} default {@code readBytesAsync} pins the completion executor. A 1-thread
     * {@code esql_external_io} pool must still finish: production must not join that pool.
     */
    public void testDiscoverSplitsAsyncCompletesOnSingleThreadIoPool() throws Exception {
        int files = 2;
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        RangeAwareFormatReader delayedReader = delayedAsyncRangeReader(started, release, new CopyOnWriteArrayList<>(), null, null);
        ExecutorService io = Executors.newFixedThreadPool(
            1,
            EsExecutors.daemonThreadFactory("test", EsqlPlugin.EXTERNAL_IO_THREAD_POOL_NAME)
        );
        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        try {
            FileSplitProvider provider = rangeAwareProvider(delayedReader, io);
            provider.discoverSplitsAsync(rangeAwareContext(files), io, future);
            assertTrue(started.await(10, TimeUnit.SECONDS));
            assertFalse(future.isDone());
            release.countDown();
            assertEquals(files, future.actionGet(30, TimeUnit.SECONDS).splits().size());
        } finally {
            release.countDown();
            io.shutdownNow();
        }
    }

    /**
     * Default {@link RangeAwareFormatReader#discoverSplitRangesAsync} runs blocking
     * {@code discoverSplitRanges} on the fan-out executor. That thread must see
     * {@link StorageRetryCancellation} so retry backoff aborts on cancel.
     */
    public void testBlockingRangeFallbackInstallsStorageRetryCancellation() {
        AtomicInteger cancelPolls = new AtomicInteger();
        AtomicBoolean sawScope = new AtomicBoolean();
        RangeAwareFormatReader reader = createMockRangeReader(List.of(new SplitRange(0, 2000)), () -> {
            int before = cancelPolls.get();
            StorageRetryCancellation.isCancelled();
            sawScope.set(cancelPolls.get() > before);
        });
        FileSplitProvider provider = rangeAwareProvider(reader, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        SplitDiscoveryContext base = rangeAwareContext(1);
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            base.metadata(),
            base.fileList(),
            base.schemaMap(),
            base.config(),
            base.partitionInfo(),
            base.filterHints(),
            base.querySchema(),
            base.unifiedSchema(),
            base.maxRecordBytes(),
            () -> {
                cancelPolls.incrementAndGet();
                return false;
            },
            base.declaredReadSpec()
        );
        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        provider.discoverSplitsAsync(ctx, EsExecutors.DIRECT_EXECUTOR_SERVICE, future);
        assertEquals(1, future.actionGet(30, TimeUnit.SECONDS).splits().size());
        assertTrue("blocking discoverSplitRanges must run inside StorageRetryCancellation", sawScope.get());
    }

    /**
     * After {@code discoverSplitRangesAsync} completes on a foreign I/O thread, the continuation
     * scheduled on the fan-out executor must still see the query {@link StorageRetryCancellation}
     * scope installed by {@link ExternalIoExecutors#restoring}.
     */
    public void testAsyncSplitRangeTaskSeesCancellationAfterForeignCompletion() throws Exception {
        AtomicInteger cancelPolls = new AtomicInteger();
        AtomicBoolean sawScopeOnExecutor = new AtomicBoolean();
        AtomicBoolean sawScopeOnForeign = new AtomicBoolean();
        ExecutorService io = Executors.newSingleThreadExecutor();
        RangeAwareFormatReader reader = new RangeAwareFormatReader() {
            @Override
            public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
                return Configured.empty(this);
            }

            @Override
            public List<SplitRange> cachedSplitRanges(StorageObject object) {
                return null;
            }

            @Override
            public List<SplitRange> discoverSplitRanges(StorageObject object) {
                return List.of(new SplitRange(0, 2000));
            }

            @Override
            public void discoverSplitRangesAsync(StorageObject object, Executor executor, ActionListener<List<SplitRange>> listener) {
                io.execute(() -> {
                    int foreignBefore = cancelPolls.get();
                    StorageRetryCancellation.isCancelled();
                    sawScopeOnForeign.set(cancelPolls.get() > foreignBefore);
                    executor.execute(() -> {
                        int before = cancelPolls.get();
                        StorageRetryCancellation.isCancelled();
                        sawScopeOnExecutor.set(cancelPolls.get() > before);
                        listener.onResponse(List.of(new SplitRange(0, 2000)));
                    });
                });
            }

            @Override
            public CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) {
                throw new UnsupportedOperationException("not called during split discovery");
            }

            @Override
            public SourceMetadata metadata(StorageObject object) {
                return null;
            }

            @Override
            public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
                return null;
            }

            @Override
            public String formatName() {
                return "parquet";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".parquet", ".parq");
            }

            @Override
            public RowPositionStrategy rowPositionStrategy() {
                return PassThroughRowPositionStrategy.INSTANCE;
            }

            @Override
            public void close() {}
        };
        try {
            FileSplitProvider provider = rangeAwareProvider(reader, io);
            SplitDiscoveryContext base = rangeAwareContext(1);
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                base.metadata(),
                base.fileList(),
                base.schemaMap(),
                base.config(),
                base.partitionInfo(),
                base.filterHints(),
                base.querySchema(),
                base.unifiedSchema(),
                base.maxRecordBytes(),
                () -> {
                    cancelPolls.incrementAndGet();
                    return false;
                },
                base.declaredReadSpec()
            );
            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, future);
            assertEquals(1, future.actionGet(30, TimeUnit.SECONDS).splits().size());
            assertFalse("foreign I/O thread must not see the query cancellation scope", sawScopeOnForeign.get());
            assertTrue("fan-out continuation must run inside StorageRetryCancellation", sawScopeOnExecutor.get());
        } finally {
            io.shutdownNow();
        }
    }

    /**
     * Sync {@link FileSplitProvider#discoverSplits} and async {@link FileSplitProvider#discoverSplitsAsync}
     * must agree on range-aware splits so tests keep using the joining path.
     */
    public void testDiscoverSplitsAsyncAgreesWithSyncForRangeAwareFiles() throws Exception {
        RangeAwareFormatReader mockReader = createMockRangeReader(List.of(new SplitRange(0, 100), new SplitRange(100, 200)));
        FileSplitProvider provider = rangeAwareProvider(mockReader, null);
        SplitDiscoveryContext ctx = rangeAwareContext(1);
        List<ExternalSplit> serial = provider.discoverSplits(ctx).splits();
        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        provider.discoverSplitsAsync(ctx, EsExecutors.DIRECT_EXECUTOR_SERVICE, future);
        SplitDiscoveryResult asyncResult = future.actionGet(30, TimeUnit.SECONDS);
        List<ExternalSplit> async = asyncResult.splits();
        assertEquals(serial.size(), async.size());
        for (int i = 0; i < serial.size(); i++) {
            FileSplit s = (FileSplit) serial.get(i);
            FileSplit a = (FileSplit) async.get(i);
            assertEquals(s.offset(), a.offset());
            assertEquals(s.length(), a.length());
        }
        if (Constants.WINDOWS == false) {
            assertThat("range-aware async discovery must accumulate cpuNanos", asyncResult.cpuNanos(), greaterThan(0L));
        }
    }

    /**
     * Invalid Parquet (IAE, even with an {@link IOException} cause) must fail planning. Unwrapping
     * any {@code IOException} would emit a whole-file split instead.
     */
    public void testDiscoverSplitsAsyncInvalidParquetDoesNotFallBackToWholeFile() {
        IllegalArgumentException invalid = new IllegalArgumentException(
            "Could not read the Parquet file: expected magic number at tail",
            new IOException("PARE")
        );
        RangeAwareFormatReader mockReader = createMockRangeReader(List.of(), () -> { throw invalid; });
        FileSplitProvider provider = rangeAwareProvider(mockReader, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        provider.discoverSplitsAsync(rangeAwareContext(1), EsExecutors.DIRECT_EXECUTOR_SERVICE, future);
        Exception e = expectThrows(Exception.class, () -> future.actionGet(30, TimeUnit.SECONDS));
        assertThat(ExceptionsHelper.stackTrace(e), containsString("Could not read the Parquet file"));
    }

    /**
     * Parsed-footer cache hits must not occupy {@link org.elasticsearch.common.util.concurrent.ThrottledIterator}
     * GET permits. Sixteen in-flight miss GETs fill the pinning cap; eight hits still complete.
     */
    public void testDiscoverSplitsAsyncCachedFootersSkipThrottle() throws Exception {
        int misses = 16;
        int hits = 8;
        CountDownLatch started = new CountDownLatch(misses);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger cacheHits = new AtomicInteger();
        RangeAwareFormatReader reader = delayedAsyncRangeReader(
            started,
            release,
            new CopyOnWriteArrayList<>(),
            null,
            null,
            name -> name.startsWith("hit-"),
            cacheHits
        );
        // Each miss blocks an IO thread on release.await(), so the pool must be at least as large
        // as the number of misses for all readBytesAsync callbacks to start concurrently.
        // MAX_CONCURRENT_REQUESTS=0 disables the permit semaphore so splitDiscoveryConcurrency()
        // returns MAX_PARALLEL_SPLIT_DISCOVERY (=16=misses) instead of the memory-bounded default,
        // which can be <16 on constrained machines. Without this, the ThrottledIterator starts
        // fewer than misses items; they block on release, the rest never start, and the latch times out.
        Settings providerSettings = Settings.builder().put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), 0).build();
        ExecutorService io = Executors.newFixedThreadPool(
            misses + 4,
            EsExecutors.daemonThreadFactory("test", EsqlPlugin.EXTERNAL_IO_THREAD_POOL_NAME)
        );
        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        try {
            FileSplitProvider provider = rangeAwareProvider(reader, io, providerSettings);
            List<StorageEntry> entries = new ArrayList<>(misses + hits);
            for (int i = 0; i < misses; i++) {
                entries.add(new StorageEntry(StoragePath.of("s3://b/miss-" + i + ".parquet"), 2000, Instant.EPOCH));
            }
            for (int i = 0; i < hits; i++) {
                entries.add(new StorageEntry(StoragePath.of("s3://b/hit-" + i + ".parquet"), 2000, Instant.EPOCH));
            }
            FileList fileList = GlobExpander.fileListOf(entries, "s3://b/*.parquet");
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
            provider.discoverSplitsAsync(ctx, io, future);
            assertTrue("miss GETs must start", started.await(10, TimeUnit.SECONDS));
            assertEquals("cache hits must not wait for GET permits", hits, cacheHits.get());
            assertFalse("discovery waits on held miss GETs", future.isDone());
            release.countDown();
            assertEquals(misses + hits, future.actionGet(30, TimeUnit.SECONDS).splits().size());
        } finally {
            release.countDown();
            io.shutdownNow();
        }
    }

    /** All parsed-footer hits: no {@code readBytesAsync}, splits still emitted. */
    public void testDiscoverSplitsAsyncAllCachedFootersIssueNoGets() throws Exception {
        int files = 24;
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger cacheHits = new AtomicInteger();
        RangeAwareFormatReader reader = delayedAsyncRangeReader(
            started,
            release,
            new CopyOnWriteArrayList<>(),
            null,
            null,
            name -> name.endsWith(".parquet"),
            cacheHits
        );
        ExecutorService io = Executors.newFixedThreadPool(
            4,
            EsExecutors.daemonThreadFactory("test", EsqlPlugin.EXTERNAL_IO_THREAD_POOL_NAME)
        );
        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        try {
            FileSplitProvider provider = rangeAwareProvider(reader, io);
            provider.discoverSplitsAsync(rangeAwareContext(files), io, future);
            SplitDiscoveryResult result = future.actionGet(30, TimeUnit.SECONDS);
            assertEquals(files, result.splits().size());
            assertEquals(files, cacheHits.get());
            assertEquals("cached footers must not issue a GET", 1, started.getCount());
            if (Constants.WINDOWS == false) {
                assertThat("cache-hit extract must record cpuNanos", result.cpuNanos(), greaterThan(0L));
            }
        } finally {
            release.countDown();
            io.shutdownNow();
        }
    }

    /**
     * Cache hits stay GET-free at a few thousand files. Misses still issue one {@code readBytesAsync}
     * each — the same count an eager task list would have issued. A second footer read per file fails this.
     */
    public void testMixedCachedFootersKeepEagerGetCount() throws Exception {
        int hits = 1500;
        int misses = 500;
        AtomicInteger gets = new AtomicInteger();
        AtomicInteger cacheHits = new AtomicInteger();
        RangeAwareFormatReader reader = countingCachedRangeReader(
            name -> name.startsWith("hit-"),
            name -> List.of(new SplitRange(0, 2000)),
            gets,
            cacheHits
        );
        ExecutorService io = Executors.newFixedThreadPool(
            4,
            EsExecutors.daemonThreadFactory("test", EsqlPlugin.EXTERNAL_IO_THREAD_POOL_NAME)
        );
        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        try {
            FileSplitProvider provider = rangeAwareProvider(reader, io);
            List<StorageEntry> entries = new ArrayList<>(hits + misses);
            for (int i = 0; i < hits; i++) {
                entries.add(new StorageEntry(StoragePath.of("s3://b/hit-" + i + ".parquet"), 2000, Instant.EPOCH));
            }
            for (int i = 0; i < misses; i++) {
                entries.add(new StorageEntry(StoragePath.of("s3://b/miss-" + i + ".parquet"), 2000, Instant.EPOCH));
            }
            FileList fileList = GlobExpander.fileListOf(entries, "s3://b/*.parquet");
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
            provider.discoverSplitsAsync(ctx, io, future);
            SplitDiscoveryResult result = future.actionGet(60, TimeUnit.SECONDS);
            assertEquals(hits + misses, result.splits().size());
            assertEquals(hits, cacheHits.get());
            assertEquals("one GET per miss and none per hit", misses, gets.get());
        } finally {
            io.shutdownNow();
        }
    }

    /** Thousands of parsed-footer hits: no GET, and no file-task shell. */
    public void testThousandsOfCacheHitsIssueNoGetsOrFileTasks() throws Exception {
        int files = 2000;
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger cacheHits = new AtomicInteger();
        RangeAwareFormatReader reader = delayedAsyncRangeReader(
            started,
            release,
            new CopyOnWriteArrayList<>(),
            null,
            null,
            name -> name.endsWith(".parquet"),
            cacheHits
        );
        ExecutorService io = Executors.newFixedThreadPool(
            4,
            EsExecutors.daemonThreadFactory("test", EsqlPlugin.EXTERNAL_IO_THREAD_POOL_NAME)
        );
        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        try {
            FileSplitProvider provider = rangeAwareProvider(reader, io);
            provider.resetLiveFileTasks();
            provider.discoverSplitsAsync(rangeAwareContext(files), io, future);
            SplitDiscoveryResult result = future.actionGet(60, TimeUnit.SECONDS);
            assertEquals(files, result.splits().size());
            assertEquals(files, cacheHits.get());
            assertEquals("cached footers must not issue a GET", 1, started.getCount());
            assertEquals(0, provider.peakLiveFileTasks());
            assertEquals(0, provider.liveFileTasks());
        } finally {
            release.countDown();
            io.shutdownNow();
        }
    }

    /**
     * Miss planning constructs a file task only inside the throttle slot. The mock reports
     * {@link org.elasticsearch.xpack.esql.datasources.spi.StorageObject#readBytesAsyncReleasesExecutor()}
     * so planning uses {@link ExternalSourceSettings#externalIoThreads}, which can exceed the pinning
     * cap. Peak live shells stay within the concurrency {@code gatherAsync} was actually given.
     * A request cap of 2 collapses that value onto {@link FileSplitProvider#splitDiscoveryConcurrency()}
     * and would stay green if the production cap later moved.
     */
    public void testFileTaskWindowBoundedByDiscoveryConcurrency() throws Exception {
        int files = 2000;
        Settings providerSettings = Settings.builder().put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), 32).build();
        int externalThreads = ExternalSourceSettings.externalIoThreads(providerSettings);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        RangeAwareFormatReader reader = delayedAsyncRangeReader(started, release, new CopyOnWriteArrayList<>(), null, null);
        ExecutorService io = Executors.newFixedThreadPool(
            externalThreads + 4,
            EsExecutors.daemonThreadFactory("test", EsqlPlugin.EXTERNAL_IO_THREAD_POOL_NAME)
        );
        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        try {
            FileSplitProvider provider = rangeAwareProvider(reader, io, providerSettings, true);
            provider.resetLiveFileTasks();
            provider.discoverSplitsAsync(rangeAwareContext(files), io, future);
            int gatherConcurrency = provider.planningGatherConcurrency();
            assertThat(gatherConcurrency, greaterThan(0));
            if (externalThreads > FileSplitProvider.MAX_PARALLEL_SPLIT_DISCOVERY) {
                assertThat(
                    "releasing parquet must not fall back to the pinning cap",
                    gatherConcurrency,
                    greaterThan(FileSplitProvider.MAX_PARALLEL_SPLIT_DISCOVERY)
                );
            }
            assertThat(provider.peakLiveFileTasks(), greaterThan(0));
            assertThat(provider.peakLiveFileTasks(), lessThanOrEqualTo(gatherConcurrency));
            assertThat(provider.liveFileTasks(), lessThanOrEqualTo(gatherConcurrency));
            assertTrue("in-flight misses must start", started.await(30, TimeUnit.SECONDS));
            release.countDown();
            assertEquals(files, future.actionGet(60, TimeUnit.SECONDS).splits().size());
            assertEquals(0, provider.liveFileTasks());
            assertThat(provider.peakLiveFileTasks(), lessThanOrEqualTo(gatherConcurrency));
        } finally {
            release.countDown();
            io.shutdownNow();
        }
    }

    public void testFrozenPartitionMapSharedAcrossRangeSplits() {
        long copiesBefore = FileSplit.defensivePartitionMapCopies();
        RangeAwareFormatReader reader = createMockRangeReader(List.of(new SplitRange(0, 100), new SplitRange(100, 100)));
        FileSplitProvider splitter = rangeAwareProvider(reader, null);
        List<ExternalSplit> splits = splitter.discoverSplits(rangeAwareContext(1)).splits();

        assertEquals(2, splits.size());
        Map<String, Object> first = ((FileSplit) splits.get(0)).partitionValues();
        Map<String, Object> second = ((FileSplit) splits.get(1)).partitionValues();
        assertSame(first, second);
        assertEquals(copiesBefore, FileSplit.defensivePartitionMapCopies());
        assertNull(first.get(FileMetadataColumns.MODIFIED));
        expectThrows(UnsupportedOperationException.class, () -> first.put("x", 1));
    }

    public void testSiblingFilesShareHiveValuesAndDirectory() {
        StorageEntry first = new StorageEntry(
            StoragePath.of("s3://bucket/region=east/year=2024/id=3000000000/a.parquet"),
            10,
            Instant.EPOCH
        );
        StorageEntry second = new StorageEntry(
            StoragePath.of("s3://bucket/region=east/year=2024/id=3000000000/b.parquet"),
            20,
            Instant.EPOCH
        );
        List<StorageEntry> entries = List.of(first, second);
        PartitionMetadata meta = HivePartitionDetector.INSTANCE.detect(entries, warning -> {});
        FileList fileList = GlobExpander.fileListOf(entries, "s3://bucket/region=east/year=2024/id=3000000000/*.parquet");
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), meta, List.of());

        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();
        assertEquals(2, splits.size());
        Map<String, Object> left = ((FileSplit) splits.get(0)).partitionValues();
        Map<String, Object> right = ((FileSplit) splits.get(1)).partitionValues();
        assertNotSame(left, right);
        assertSame(left.get("region"), right.get("region"));
        assertSame(left.get("year"), right.get("year"));
        assertSame(left.get("id"), right.get("id"));
        assertEquals("east", left.get("region"));
        assertEquals(2024, left.get("year"));
        assertEquals(3000000000L, left.get("id"));
        assertFalse(left.containsKey(FileMetadataColumns.PATH));
        assertFalse(left.containsKey(FileMetadataColumns.NAME));
        assertFalse(left.containsKey(FileMetadataColumns.DIRECTORY));
        assertFalse(right.containsKey(FileMetadataColumns.DIRECTORY));
        assertSame(meta.getValue(0, "year"), left.get("year"));
        assertNull(left.get(FileMetadataColumns.MODIFIED));
    }

    /** A hive-only retain set has an empty overlay, so siblings in one directory are the same map. */
    public void testHiveOnlyRetainSetSharesDirectoryTuple() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://bucket/year=2024/month=01/a.parquet"), 10, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://bucket/year=2024/month=01/b.parquet"), 20, Instant.EPOCH)
        );
        PartitionMetadata meta = HivePartitionDetector.INSTANCE.detect(entries, warning -> {});
        FileList fileList = GlobExpander.fileListOf(entries, "s3://bucket/year=2024/month=01/*.parquet");
        List<ExternalSplit> splits = provider.discoverSplits(retainedContext(fileList, meta, Set.of("year", "month"), List.of())).splits();

        assertEquals(2, splits.size());
        Map<String, Object> left = ((FileSplit) splits.get(0)).partitionValues();
        Map<String, Object> right = ((FileSplit) splits.get(1)).partitionValues();
        assertSame(left, right);
        assertEquals(Map.of("year", 2024, "month", 1), left);
        expectThrows(UnsupportedOperationException.class, () -> left.put("x", 1));
    }

    /** Each parent directory publishes one tuple. Files in that directory share it; the other directory does not. */
    public void testTwoDirectoriesPublishTwoSharedTuples() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://bucket/year=2024/month=01/a.parquet"), 10, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://bucket/year=2024/month=01/b.parquet"), 20, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://bucket/year=2024/month=02/c.parquet"), 30, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://bucket/year=2024/month=02/d.parquet"), 40, Instant.EPOCH)
        );
        PartitionMetadata meta = HivePartitionDetector.INSTANCE.detect(entries, warning -> {});
        FileList fileList = GlobExpander.fileListOf(entries, "s3://bucket/year=2024/month=*/*.parquet");
        List<ExternalSplit> splits = provider.discoverSplits(retainedContext(fileList, meta, Set.of("year", "month"), List.of())).splits();

        assertEquals(4, splits.size());
        Map<String, Object> january = ((FileSplit) splits.get(0)).partitionValues();
        assertSame(january, ((FileSplit) splits.get(1)).partitionValues());
        Map<String, Object> february = ((FileSplit) splits.get(2)).partitionValues();
        assertSame(february, ((FileSplit) splits.get(3)).partitionValues());
        assertNotSame(january, february);
        assertEquals(1, january.get("month"));
        assertEquals(2, february.get("month"));
    }

    /**
     * Hive values stay on the shared tuple. {@code _file.size} is an overlay, so the maps differ but compare
     * equal to one flat map. Naming {@code _file.name} does not store it; that key is derived at read.
     */
    public void testHivePlusFileSizeUsesOverlay() {
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of("s3://bucket/year=2024/a.parquet"), 10, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://bucket/year=2024/b.parquet"), 20, Instant.EPOCH)
        );
        PartitionMetadata meta = HivePartitionDetector.INSTANCE.detect(entries, warning -> {});
        FileList fileList = GlobExpander.fileListOf(entries, "s3://bucket/year=2024/*.parquet");
        long copiesBefore = FileSplit.defensivePartitionMapCopies();
        List<ExternalSplit> splits = provider.discoverSplits(
            retainedContext(fileList, meta, Set.of("year", FileMetadataColumns.NAME, FileMetadataColumns.SIZE), List.of())
        ).splits();

        assertEquals(copiesBefore, FileSplit.defensivePartitionMapCopies());
        Map<String, Object> left = ((FileSplit) splits.get(0)).partitionValues();
        Map<String, Object> right = ((FileSplit) splits.get(1)).partitionValues();
        assertNotSame(left, right);
        assertSame(left.get("year"), right.get("year"));
        assertEquals(2024, left.get("year"));
        assertFalse(left.containsKey(FileMetadataColumns.NAME));
        assertEquals(10L, left.get(FileMetadataColumns.SIZE));
        assertEquals(20L, right.get(FileMetadataColumns.SIZE));
        assertEquals(Map.of("year", 2024, FileMetadataColumns.SIZE, 10L), left);
        assertEquals(List.of("year", FileMetadataColumns.SIZE), new ArrayList<>(left.keySet()));
        expectThrows(UnsupportedOperationException.class, () -> left.put("x", 1));
    }

    /**
     * A directory-grouped listing stores one partition row per directory and maps files to it by position.
     * Every split must still carry its own directory's values on the filter path, the unfiltered path and
     * the known-projection path, which each read the shared rows differently.
     * <p>
     * The shared rows are built directly so the check does not depend on which encoding the compactor picks
     * by size; the compacted listing is then checked the same way, whichever encoding it ended up with.
     */
    public void testSharedRowsResolvePerFileValues() {
        String base = "s3://bucket/data/";
        List<StorageEntry> entries = List.of(
            new StorageEntry(StoragePath.of(base + "year=2024/month=1/a.parquet"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of(base + "year=2024/month=1/b.parquet"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of(base + "year=2024/month=1/c.parquet"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of(base + "year=2024/month=2/d.parquet"), 100, Instant.EPOCH),
            new StorageEntry(StoragePath.of(base + "year=2024/month=2/e.parquet"), 100, Instant.EPOCH)
        );
        PartitionMetadata detected = HivePartitionDetector.INSTANCE.detect(entries, WarningSinks.FAILING);
        FileList raw = GlobExpander.fileListOf(entries, base + "**/*.parquet", detected);

        PartitionMetadata shared = detected.shareByGroups(new short[] { 0, 0, 0, 1, 1 }, 2);
        assertEquals(5, shared.fileCount());
        assertEquals("one row per directory", 2, shared.rowCount());
        assertPerFileMonthValues(raw, shared, base);

        FileList compacted = GlobExpander.compact(raw, base);
        assertEquals(5, compacted.partitionMetadata().fileCount());
        assertPerFileMonthValues(compacted, compacted.partitionMetadata(), base);
    }

    private void assertPerFileMonthValues(FileList listing, PartitionMetadata metadata, String base) {
        List<ExternalSplit> all = provider.discoverSplits(new SplitDiscoveryContext(null, listing, Map.of(), metadata, List.of())).splits();
        assertEquals(5, all.size());
        for (ExternalSplit s : all) {
            FileSplit split = (FileSplit) s;
            int expectedMonth = split.path().toString().contains("/month=1/") ? 1 : 2;
            assertEquals(split.path().toString(), expectedMonth, split.partitionValues().get("month"));
            assertEquals(2024, split.partitionValues().get("year"));
        }

        List<Expression> filters = List.of(new Equals(SRC, fieldAttr("month"), intLiteral(2)));
        List<ExternalSplit> filtered = provider.discoverSplits(new SplitDiscoveryContext(null, listing, Map.of(), metadata, filters))
            .splits();
        assertEquals(
            List.of(StoragePath.of(base + "year=2024/month=2/d.parquet"), StoragePath.of(base + "year=2024/month=2/e.parquet")),
            filtered.stream().map(s -> ((FileSplit) s).path()).toList()
        );

        List<ExternalSplit> projected = provider.discoverSplits(retainedContext(listing, metadata, Set.of("month"), List.of())).splits();
        assertEquals(5, projected.size());
        for (ExternalSplit s : projected) {
            FileSplit split = (FileSplit) s;
            int expectedMonth = split.path().toString().contains("/month=1/") ? 1 : 2;
            assertEquals(split.path().toString(), Map.of("month", expectedMonth), split.partitionValues());
        }
    }

    private static int probeConcurrencyFor(Settings settings) {
        return new FileSplitProvider(1024, new DecompressionCodecRegistry(), null, null, settings).splitDiscoveryConcurrency();
    }

    /**
     * With a discovery executor the boundary probes of a multi-file query run concurrently, and they produce
     * exactly the splits the serial path produces. The two must agree: probing fixed stride offsets makes each
     * probe independent of the others, so the order they complete in cannot change the boundary set.
     */
    public void testStridedProbesRunConcurrentlyAndAgreeWithSerialDiscovery() throws Exception {
        Map<String, byte[]> payloads = Map.of("one.csv", delimitedPayload("a,b,c\n"), "two.csv", delimitedPayload("d,e,f\n"));
        // Two probes per file (stride and minimum segment are both 1 MiB against a ~3.5 MiB payload).
        StreamTracking tracking = new StreamTracking(2);

        List<ExternalSplit> serial = discoverPlainCsvSplits(payloads, CSV_MIN_SEGMENT_BYTES, null, null);
        ExecutorService executor = Executors.newFixedThreadPool(4);
        List<ExternalSplit> parallel;
        try {
            parallel = discoverPlainCsvSplits(payloads, CSV_MIN_SEGMENT_BYTES, executor, tracking);
        } finally {
            executor.shutdown();
        }

        assertThat("both files must macro-split", serial.size(), greaterThan(2));
        assertEquals("parallel probing must not change the split set", describe(serial), describe(parallel));
        assertThat("probes must overlap when an executor is available", tracking.peakInFlight.get(), greaterThan(1));
    }

    /**
     * Verifies that {@link SplitDiscoveryResult#cpuNanos()} is populated by the BPG executor-thread path when
     * multiple files are discovered in parallel. The coordinator-level CPU wrap in {@code ComputeService} is not
     * involved here — only the per-file accumulation inside the BPG lambda in {@link FileSplitProvider}.
     */
    public void testMultiFileParallelDiscoveryAccumulatesCpuNanos() throws Exception {
        assumeFalse("Windows has bad CPU counters, skip", Constants.WINDOWS);
        Map<String, byte[]> payloads = Map.of("one.csv", delimitedPayload("a,b,c\n"), "two.csv", delimitedPayload("d,e,f\n"));
        ExecutorService executor = Executors.newFixedThreadPool(4);
        SplitDiscoveryResult result;
        try {
            result = discoverPlainCsvSplitsResult(payloads, CSV_MIN_SEGMENT_BYTES, executor);
        } finally {
            executor.shutdown();
        }
        assertThat("BPG executor threads must accumulate cpuNanos", result.cpuNanos(), greaterThan(0L));
    }

    /**
     * Verifies that Phase 3 (parallel boundary probing) accumulates CPU into {@link SplitDiscoveryResult#cpuNanos()}
     * when multiple files are large enough to require newline boundary probing and an executor is available.
     * The BPG lambda in {@code probeDeferredBoundaries} must wrap each probe with {@link ThreadCpuTimer}.
     */
    public void testMultiFileParallelProbeAccumulatesCpuNanos() throws Exception {
        assumeFalse("Windows has bad CPU counters, skip", Constants.WINDOWS);
        // Files ~3.5x stride → each file needs exactly one probe position in Phase 3.
        long stride = 2 * CSV_MIN_SEGMENT_BYTES;
        Map<String, byte[]> payloads = Map.of("one.csv", delimitedPayload("a,b,c\n"), "two.csv", delimitedPayload("d,e,f\n"));
        ExecutorService executor = Executors.newFixedThreadPool(4);
        SplitDiscoveryResult result;
        try {
            result = discoverPlainCsvSplitsResult(payloads, stride, executor);
        } finally {
            executor.shutdown();
        }
        assertThat("Phase 3 BPG probe threads must accumulate cpuNanos", result.cpuNanos(), greaterThan(0L));
    }

    /**
     * Production Phase-2 ({@link FileSplitProvider#discoverSplitsAsync}) must still populate
     * {@link SplitDiscoveryResult#cpuNanos()} when files never probe. Planning CPU runs after
     * the IO hop; wrapping only the joining BPG path is not enough.
     */
    public void testAsyncSplitDiscoveryAccumulatesCpuNanos() throws Exception {
        assumeFalse("Windows has bad CPU counters, skip", Constants.WINDOWS);
        Map<String, byte[]> payloads = Map.of("one.csv", delimitedPayload("a,b,c\n"), "two.csv", delimitedPayload("d,e,f\n"));
        ExecutorService executor = Executors.newFixedThreadPool(4);
        SplitDiscoveryResult result;
        try {
            result = discoverPlainCsvSplitsAsyncResult(payloads, CSV_MIN_SEGMENT_BYTES, executor);
        } finally {
            executor.shutdown();
        }
        assertThat("async Phase-2 fan-out must accumulate cpuNanos", result.cpuNanos(), greaterThan(0L));
    }

    /**
     * Async Phase-3 probes must land on the recording fan-out executor the same way joining BPG does.
     */
    public void testAsyncSplitDiscoveryProbesAccumulateCpuNanos() throws Exception {
        assumeFalse("Windows has bad CPU counters, skip", Constants.WINDOWS);
        long stride = 2 * CSV_MIN_SEGMENT_BYTES;
        Map<String, byte[]> payloads = Map.of("one.csv", delimitedPayload("a,b,c\n"), "two.csv", delimitedPayload("d,e,f\n"));
        ExecutorService executor = Executors.newFixedThreadPool(4);
        SplitDiscoveryResult result;
        try {
            result = discoverPlainCsvSplitsAsyncResult(payloads, stride, executor);
        } finally {
            executor.shutdown();
        }
        assertThat("async Phase-3 probes must accumulate cpuNanos", result.cpuNanos(), greaterThan(0L));
    }

    /**
     * Two files with different row widths produce different probe boundaries. Asserts each file's split offsets by
     * value so a cross-file misbind in {@code probeDeferredBoundaries} — swapping the outcome lists while the file
     * lengths stay the same — fails rather than passing silently. Every multi-file fixture that uses fixed-width rows
     * of the same width has identical boundary sets across files, which leaves that seam untested.
     */
    public void testTwoFilesWithDifferentRowWidthsGetTheirOwnBoundaries() throws IOException {
        long stride = CSV_MIN_SEGMENT_BYTES;
        // Row widths are not divisors of the stride (stride = 2^20), so probes land mid-record and the boundary
        // found depends on the width. The two widths differ, so the two files' boundary sets differ:
        // stride % 6 = 4 → boundary 2 bytes past each stride offset in the narrow file
        // stride % 25 = 1 → boundary 24 bytes past each stride offset in the wide file
        byte[] narrowPayload = delimitedPayload("a,b,c\n");                    // 6-byte rows
        byte[] widePayload = delimitedPayload("aaaa,bbbb,cccc,dddd,eeee\n");   // 25-byte rows

        RecordSplitter splitter = stridedSplitter();
        Set<Long> narrowStarts = trueRecordStarts(splitter, narrowPayload);
        Set<Long> wideStarts = trueRecordStarts(splitter, widePayload);
        assertNotEquals("files with different row widths must have different boundary sets", narrowStarts, wideStarts);

        List<ExternalSplit> splits = discoverPlainCsvSplits(
            Map.of("narrow.csv", narrowPayload, "wide.csv", widePayload),
            stride,
            null,
            null
        );

        List<Long> narrowOffsets = new ArrayList<>();
        List<Long> wideOffsets = new ArrayList<>();
        for (ExternalSplit s : splits) {
            FileSplit fs = (FileSplit) s;
            String path = fs.path().toString();
            if (path.endsWith("/narrow.csv")) {
                narrowOffsets.add(fs.offset());
            } else if (path.endsWith("/wide.csv")) {
                wideOffsets.add(fs.offset());
            }
        }

        assertThat("narrow.csv must macro-split into multiple splits", narrowOffsets.size(), greaterThan(1));
        assertThat("wide.csv must macro-split into multiple splits", wideOffsets.size(), greaterThan(1));
        for (long offset : narrowOffsets) {
            assertTrue("narrow.csv split at " + offset + " must begin on a true record start of narrow.csv", narrowStarts.contains(offset));
        }
        for (long offset : wideOffsets) {
            assertTrue("wide.csv split at " + offset + " must begin on a true record start of wide.csv", wideStarts.contains(offset));
        }
    }

    /**
     * The motivating case is one very large file, not many files, so a single file's own boundary probes must run
     * concurrently. This also checks the boundaries themselves against ground truth on a payload with varying line
     * lengths, where an off-byte in the probe arithmetic would land a split mid-record: every emitted split must
     * begin at a real record start, and the splits together must cover the file exactly once.
     */
    public void testSingleLargeFileProbesConcurrentlyOnTrueRecordStarts() throws Exception {
        StringBuilder csv = new StringBuilder();
        int row = 0;
        while (csv.length() < 4 * CSV_MIN_SEGMENT_BYTES) {
            // Line lengths cycle so stride offsets land at varying depths into a record.
            csv.append(row).append(",value,").append("x".repeat(row % 37)).append('\n');
            row++;
        }
        byte[] payload = csv.toString().getBytes(StandardCharsets.UTF_8);
        Set<Long> trueStarts = trueRecordStarts(stridedSplitter(), payload);
        StreamTracking tracking = new StreamTracking(2);

        ExecutorService executor = Executors.newFixedThreadPool(4);
        List<ExternalSplit> splits;
        try {
            splits = discoverPlainCsvSplits(Map.of("big.csv", payload), 256 * 1024, executor, tracking);
        } finally {
            executor.shutdown();
        }

        assertThat("one large file must still macro-split several ways", splits.size(), greaterThan(2));
        assertThat("a single file's probes must overlap", tracking.peakInFlight.get(), greaterThan(1));
        long expectedOffset = 0;
        for (ExternalSplit split : splits) {
            FileSplit fileSplit = (FileSplit) split;
            assertEquals("splits must be contiguous", expectedOffset, fileSplit.offset());
            assertTrue("split at " + fileSplit.offset() + " must begin on a record start", trueStarts.contains(fileSplit.offset()));
            assertThat("no empty split", fileSplit.length(), greaterThan(0L));
            expectedOffset += fileSplit.length();
        }
        assertEquals("splits must cover the whole file", payload.length, expectedOffset);
    }

    /**
     * A file with no record terminator until its very last byte offers no boundary at any offset, so it is read
     * whole. The price of an offset that finds nothing is one read: it says nothing about the offsets after it,
     * so none of their reads may be skipped on the strength of it.
     */
    public void testAFileWithNoBoundaryInAnyProbeWindowIsReadWhole() throws Exception {
        long stride = 2 * CSV_MIN_SEGMENT_BYTES;
        byte[] payload = oneRecordSpanning(8 * stride);
        StreamTracking tracking = new StreamTracking(1);

        ExecutorService executor = Executors.newFixedThreadPool(4);
        List<ExternalSplit> splits;
        try {
            splits = discoverPlainCsvSplits(Map.of("long-lines.csv", payload), stride, executor, tracking);
        } finally {
            executor.shutdown();
        }

        assertEquals("a file with no usable boundary is read whole", 1, splits.size());
        int probes = RecordBoundaryProbe.stridedPositions(payload.length, stride, CSV_MIN_SEGMENT_BYTES).size();
        assertThat("the payload must offer several offsets to probe", probes, greaterThan(1));
        assertEquals("an offset that finds nothing must not suppress the others", probes, tracking.opens.get());
    }

    /**
     * {@code FROM ds | LIMIT n} with a single driver (n ≤ {@link ExternalLimitSplits#MIN_ROWS_PER_LIMIT_DRIVER})
     * issues no probes. Production discovery is {@link FileSplitProvider#discoverSplitsAsync}.
     */
    public void testASingleDriverLimitDoesNotProbePlainCsv() throws Exception {
        assertSingleDriverLimitDoesNotProbe(10, false);
        assertSingleDriverLimitDoesNotProbe(1000, false);
        assertSingleDriverLimitDoesNotProbe(ExternalLimitSplits.MIN_ROWS_PER_LIMIT_DRIVER, false);
    }

    public void testASingleDriverLimitDoesNotProbeQuotedCsv() throws Exception {
        assertSingleDriverLimitDoesNotProbe(10, true);
        assertSingleDriverLimitDoesNotProbe(1000, true);
        assertSingleDriverLimitDoesNotProbe(ExternalLimitSplits.MIN_ROWS_PER_LIMIT_DRIVER, true);
    }

    public void testASingleDriverLimitDoesNotProbeNdjson() throws Exception {
        long stride = 256 * 1024;
        byte[] payload = repeatingLines("{\"a\":1}\n", 40L * stride);
        int positions = RecordBoundaryProbe.stridedPositions(payload.length, stride, CSV_MIN_SEGMENT_BYTES).size();
        assertThat(positions, greaterThan(1));
        StreamTracking tracking = new StreamTracking(1);
        SplitDiscoveryResult result = discoverLimitedNdjson(Map.of("big.ndjson", payload), stride, tracking, 10);
        assertEquals("LIMIT 10 is one driver, so the file stays whole", 0, tracking.opens.get());
        assertEquals(0, result.splitDiscoveryProbes());
        assertEquals(1, result.splits().size());
        assertLimitedSplitsCoverFile(result.splits(), payload.length);
    }

    public void testAHundredThousandLimitCutsToDrivers() throws Exception {
        long stride = 256 * 1024;
        byte[] payload = repeatingCsv(40L * stride);
        int positions = RecordBoundaryProbe.stridedPositions(payload.length, stride, CSV_MIN_SEGMENT_BYTES).size();
        assertThat(positions, greaterThan(7));
        StreamTracking tracking = new StreamTracking(1);
        SplitDiscoveryResult result = discoverLimitedPlainCsv(Map.of("big.csv", payload), stride, tracking, 100_000, 7);
        int cuts = ExternalLimitSplits.demandCuts(100_000, 7, 1, stride, ExternalLimitSplits.DEFAULT_ROW_BYTES);
        assertEquals(6, cuts);
        assertThat(tracking.opens.get(), lessThanOrEqualTo(cuts));
        assertThat(result.splits().size(), lessThanOrEqualTo(cuts + 1));
        assertEquals(tracking.opens.get(), result.splitDiscoveryProbes());
        assertLimitedSplitsCoverFile(result.splits(), payload.length);
    }

    public void testMultiFilePoolAtLeastAsManyAsDriversIssuesNoProbes() throws Exception {
        long stride = 256 * 1024;
        byte[] payload = repeatingCsv(40L * stride);
        Map<String, byte[]> files = new LinkedHashMap<>();
        for (int i = 0; i < 8; i++) {
            files.put("f" + i + ".csv", payload);
        }
        StreamTracking tracking = new StreamTracking(1);
        SplitDiscoveryResult result = discoverLimitedPlainCsv(files, stride, tracking, 100_000, 7);
        assertEquals("eight files already cover seven drivers", 0, tracking.opens.get());
        assertEquals(0, result.splitDiscoveryProbes());
        assertEquals(8, result.splits().size());
    }

    public void testTaskConcurrencyOneIssuesNoProbes() throws Exception {
        long stride = 256 * 1024;
        byte[] payload = repeatingCsv(40L * stride);
        for (int limit : new int[] { 10, 1000, 100_000 }) {
            StreamTracking tracking = new StreamTracking(1);
            SplitDiscoveryResult result = discoverLimitedPlainCsv(Map.of("big.csv", payload), stride, tracking, limit, 1);
            assertEquals("task_concurrency 1 is one driver at LIMIT " + limit, 0, tracking.opens.get());
            assertEquals(0, result.splitDiscoveryProbes());
            assertEquals(1, result.splits().size());
        }
    }

    public void testImplicitLimitOneThousandDoesNotProbe() throws Exception {
        assertSingleDriverLimitDoesNotProbe(1000, false);
    }

    private void assertSingleDriverLimitDoesNotProbe(int rowLimit, boolean quoted) throws Exception {
        long stride = 256 * 1024;
        byte[] payload = quoted ? repeatingLines("1,\"embedded\nnewline\",ok\n", 40L * stride) : repeatingCsv(40L * stride);
        StreamTracking tracking = new StreamTracking(1);
        SplitDiscoveryResult result = quoted
            ? discoverLimitedQuotedCsv(Map.of("big.csv", payload), stride, tracking, rowLimit)
            : discoverLimitedPlainCsv(Map.of("big.csv", payload), stride, tracking, rowLimit);
        assertEquals("LIMIT " + rowLimit + " must not probe", 0, tracking.opens.get());
        assertEquals(0, result.splitDiscoveryProbes());
        assertEquals(1, result.splits().size());
        assertLimitedSplitsCoverFile(result.splits(), payload.length);
    }

    public void testWhereAndStatsDoNotTruncateTheProbeGrid() throws Exception {
        long stride = 256 * 1024;
        byte[] payload = repeatingCsv(40L * stride);
        int positions = RecordBoundaryProbe.stridedPositions(payload.length, stride, CSV_MIN_SEGMENT_BYTES).size();
        ExternalRelation relation = demandRelation();
        LogicalPlan where = new Limit(SRC, intLiteral(10), new Filter(SRC, relation, new Equals(SRC, fieldAttr("year"), intLiteral(2025))));
        LogicalPlan stats = new Limit(
            SRC,
            intLiteral(10),
            new Aggregate(SRC, relation, List.of(), List.of(new Alias(SRC, "c", new Count(SRC, intLiteral(1)))))
        );
        assertEquals("WHERE drops source demand", FormatReader.NO_LIMIT, demandFrom(where));
        assertEquals("STATS above the source drops demand", FormatReader.NO_LIMIT, demandFrom(stats));
        StreamTracking tracking = new StreamTracking(1);
        discoverLimitedPlainCsv(Map.of("big.csv", payload), stride, tracking, demandFrom(where));
        assertEquals("a query without source demand still probes the full grid", positions, tracking.opens.get());
    }

    public void testEvalAndKeepLimitsStillTruncateProbes() throws Exception {
        long stride = 256 * 1024;
        byte[] payload = repeatingCsv(40L * stride);
        ExternalRelation relation = demandRelation();
        LogicalPlan eval = new Limit(SRC, intLiteral(10), new Eval(SRC, relation, List.of(new Alias(SRC, "x", fieldAttr("year")))));
        LogicalPlan keep = new Limit(SRC, intLiteral(10), new Project(SRC, relation, List.of(fieldAttr("year"))));
        assertTrue("EVAL is Streaming", eval.children().get(0) instanceof Streaming);
        assertTrue("KEEP is Streaming", keep.children().get(0) instanceof Streaming);
        assertEquals(10, demandFrom(eval));
        assertEquals(10, demandFrom(keep));
        StreamTracking tracking = new StreamTracking(1);
        SplitDiscoveryResult result = discoverLimitedPlainCsv(Map.of("big.csv", payload), stride, tracking, demandFrom(eval));
        assertEquals("EVAL/KEEP are Streaming, so a single-driver LIMIT still issues no probes", 0, tracking.opens.get());
        assertEquals(1, result.splits().size());
        assertLimitedSplitsCoverFile(result.splits(), payload.length);
    }

    public void testANoneAtTheFirstOffsetDoesNotCollapseALimitedFile() throws Exception {
        long stride = 2 * CSV_MIN_SEGMENT_BYTES;
        byte[] head = oneRecordSpanning(2 * stride);
        byte[] tail = repeatingCsv(10L * stride);
        byte[] payload = new byte[head.length + tail.length];
        System.arraycopy(head, 0, payload, 0, head.length);
        System.arraycopy(tail, 0, payload, head.length, tail.length);
        int positions = RecordBoundaryProbe.stridedPositions(payload.length, stride, CSV_MIN_SEGMENT_BYTES).size();
        assertThat(positions, greaterThan(7));
        StreamTracking tracking = new StreamTracking(1);
        SplitDiscoveryResult result = discoverLimitedPlainCsv(Map.of("mixed.csv", payload), stride, tracking, 100_000, 7);
        assertThat("a NONE at the first offset must not become a whole-file split", result.splits().size(), greaterThan(1));
        assertLimitedSplitsCoverFile(result.splits(), payload.length);
        assertThat(tracking.opens.get(), greaterThan(0));
    }

    public void testAWaveThatFindsNothingFallsBackToTheRestOfTheGrid() throws Exception {
        long stride = 2 * CSV_MIN_SEGMENT_BYTES;
        byte[] payload = oneRecordSpanning(40L * stride);
        int positions = RecordBoundaryProbe.stridedPositions(payload.length, stride, CSV_MIN_SEGMENT_BYTES).size();
        assertThat(positions, greaterThan(7));
        StreamTracking tracking = new StreamTracking(1);
        SplitDiscoveryResult result = discoverLimitedPlainCsv(Map.of("long.csv", payload), stride, tracking, 100_000, 7);
        assertEquals("fallback must probe every offset when the wave finds nothing", positions, tracking.opens.get());
        assertEquals(1, result.splits().size());
        assertEquals(positions, result.splitDiscoveryProbes());
    }

    public void testMultiFileDemandSpendsTheCutsInListingOrder() throws Exception {
        long stride = 256 * 1024;
        byte[] payload = repeatingCsv(40L * stride);
        Map<String, byte[]> files = new LinkedHashMap<>();
        files.put("z.csv", payload);
        files.put("m.csv", payload);
        files.put("a.csv", payload);
        StreamTracking tracking = new StreamTracking(1);
        SplitDiscoveryResult result = discoverLimitedPlainCsv(files, stride, tracking, 100_000, 7);
        int cuts = ExternalLimitSplits.demandCuts(100_000, 7, files.size(), stride, ExternalLimitSplits.DEFAULT_ROW_BYTES);
        assertEquals(4, cuts);
        assertThat("later files must not be probed past the leftover cuts", tracking.opens.get(), lessThanOrEqualTo(cuts));
        Map<String, List<FileSplit>> byFile = new LinkedHashMap<>();
        for (ExternalSplit split : result.splits()) {
            FileSplit fileSplit = (FileSplit) split;
            byFile.computeIfAbsent(fileSplit.path().objectName(), k -> new ArrayList<>()).add(fileSplit);
        }
        assertEquals(3, byFile.size());
        assertThat("the first listed file is still cut", byFile.get("z.csv").size(), greaterThan(1));
        assertEquals("files past the leftover cuts are one whole-file split", 1, byFile.get("a.csv").size());
        assertEquals(payload.length, byFile.get("a.csv").get(0).length());
    }

    public void testALimitedQuotedCsvWalkStopsAfterTheCuts() throws Exception {
        long stride = CSV_MIN_SEGMENT_BYTES;
        String quotedLine = "1,\"embedded\nnewline\",ok\n";
        byte[] payload = repeatingLines(quotedLine, 40L * stride);
        StreamTracking tracking = new StreamTracking(1);
        SplitDiscoveryResult limited = discoverLimitedQuotedCsv(Map.of("quoted.csv", payload), stride, tracking, 100_000, 7);
        int cuts = ExternalLimitSplits.demandCuts(100_000, 7, 1, stride, ExternalLimitSplits.DEFAULT_ROW_BYTES);
        assertEquals(6, cuts);
        assertThat("quoted walk under LIMIT must stop after the leftover cuts", limited.splits().size(), lessThanOrEqualTo(cuts + 1));
        assertThat(limited.splits().size(), greaterThan(1));
        assertThat(
            "AMBIGUOUS steps issue at most two GETs per start after 0",
            tracking.opens.get(),
            lessThanOrEqualTo(2 * Math.max(cuts, 1))
        );
        assertEquals("profile probes count issued GETs", tracking.opens.get(), limited.splitDiscoveryProbes());
        assertLimitedSplitsCoverFile(limited.splits(), payload.length);
        FileSplit first = (FileSplit) limited.splits().get(0);
        FileSplit last = (FileSplit) limited.splits().get(limited.splits().size() - 1);
        assertEquals("true", first.config().get(FileSplitProvider.FIRST_SPLIT_KEY));
        assertEquals("true", last.config().get(FileSplitProvider.LAST_SPLIT_KEY));
    }

    public void testMultiFileQuotedDemandSpendsTheWalkInListingOrder() throws Exception {
        long stride = CSV_MIN_SEGMENT_BYTES;
        String quotedLine = "1,\"embedded\nnewline\",ok\n";
        byte[] payload = repeatingLines(quotedLine, 40L * stride);
        Map<String, byte[]> files = new LinkedHashMap<>();
        files.put("z.csv", payload);
        files.put("m.csv", payload);
        files.put("a.csv", payload);
        StreamTracking tracking = new StreamTracking(1);
        SplitDiscoveryResult result = discoverLimitedQuotedCsv(files, stride, tracking, 100_000, 7);
        int cuts = ExternalLimitSplits.demandCuts(100_000, 7, files.size(), stride, ExternalLimitSplits.DEFAULT_ROW_BYTES);
        Map<String, List<FileSplit>> byFile = new LinkedHashMap<>();
        for (ExternalSplit split : result.splits()) {
            FileSplit fileSplit = (FileSplit) split;
            byFile.computeIfAbsent(fileSplit.path().objectName(), k -> new ArrayList<>()).add(fileSplit);
        }
        assertEquals(3, byFile.size());
        assertThat("the first listed quoted file is still cut", byFile.get("z.csv").size(), greaterThan(1));
        assertThat(byFile.get("z.csv").size(), lessThanOrEqualTo(cuts + 1));
        assertEquals("quoted files past the leftover cuts are one whole-file split", 1, byFile.get("a.csv").size());
        assertEquals(payload.length, byFile.get("a.csv").get(0).length());
        assertThat("later quoted files must not walk", tracking.opens.get(), lessThanOrEqualTo(2 * Math.max(cuts, 1)));
    }

    public void testProbeWaveSizeIsDemandCutsNotConcurrencyFloor() {
        FileSplitProvider provider = new FileSplitProvider();
        long stride = 64L << 20;
        assertEquals(0, provider.probeWaveSize(10, stride, 237));
        assertEquals(0, provider.probeWaveSize(1000, stride, 237));
        assertEquals(237, provider.probeWaveSize(FormatReader.NO_LIMIT, stride, 237));
        assertEquals(0, provider.probeWaveSize(10, stride, 4));
        assertEquals(6, provider.probeWaveSize(100_000, stride, 237, 7, 1));
        assertEquals(0, provider.probeWaveSize(100_000, stride, 237, 7, 8));
        assertEquals(1, provider.provenBoundaryCap(10, stride));
        assertEquals(Integer.MAX_VALUE, provider.provenBoundaryCap(FormatReader.NO_LIMIT, stride));
        assertEquals(7, provider.provenBoundaryCap(100_000, stride, 7, 1));
    }

    public void testSourceMetadataCarriesSampleWidth() {
        SourceMetadata meta = new SimpleSourceMetadata(
            List.of(),
            "csv",
            "s3://b/a.csv",
            null,
            null,
            SourceMetadata.withSample(Map.of(), 46_600L, 10),
            Map.of()
        );
        assertEquals(46_600L, meta.sampleBytes());
        assertEquals(10, meta.sampleRows());
        assertEquals(0L, new SimpleSourceMetadata(List.of(), "csv", "s3://b/a.csv").sampleBytes());
        assertEquals(0, new SimpleSourceMetadata(List.of(), "csv", "s3://b/a.csv").sampleRows());
    }

    public void testRowBytesUsesInferredSampleWidth() {
        SourceMetadata meta = new SimpleSourceMetadata(
            List.of(),
            "csv",
            "s3://b/a.csv",
            null,
            null,
            SourceMetadata.withSample(Map.of(), 46_600L, 10),
            Map.of()
        );
        SplitDiscoveryContext inferred = sampleWidthContext(meta, DeclaredReadSpec.NONE);
        assertEquals(4_660L, FileSplitProvider.rowBytes(inferred));
        assertEquals(0, ExternalLimitSplits.demandCuts(100_000, 19, 8, 64L << 20, FileSplitProvider.rowBytes(inferred)));
    }

    public void testRowBytesKeepsDefaultForDeclaredMapping() {
        SourceMetadata meta = new SimpleSourceMetadata(
            List.of(),
            "csv",
            "s3://b/a.csv",
            null,
            null,
            SourceMetadata.withSample(Map.of(), 46_600L, 10),
            Map.of()
        );
        SplitDiscoveryContext declared = sampleWidthContext(meta, DeclaredReadSpec.of(Map.of("col", "name")));
        assertEquals(ExternalLimitSplits.DEFAULT_ROW_BYTES, FileSplitProvider.rowBytes(declared));
        SplitDiscoveryContext missing = sampleWidthContext(null, DeclaredReadSpec.NONE);
        assertEquals(ExternalLimitSplits.DEFAULT_ROW_BYTES, FileSplitProvider.rowBytes(missing));
    }

    private static SplitDiscoveryContext sampleWidthContext(SourceMetadata metadata, DeclaredReadSpec declaredReadSpec) {
        return new SplitDiscoveryContext(
            metadata,
            FileList.EMPTY,
            Map.of(),
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            ExternalSchema.EMPTY,
            null,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            declaredReadSpec,
            Set.of(),
            null,
            100_000,
            null,
            7
        );
    }

    private static SplitDiscoveryResult discoverLimitedQuotedCsv(
        Map<String, byte[]> payloads,
        long stride,
        StreamTracking tracking,
        int rowLimit
    ) {
        return discoverLimitedQuotedCsv(payloads, stride, tracking, rowLimit, 0);
    }

    private static SplitDiscoveryResult discoverLimitedQuotedCsv(
        Map<String, byte[]> payloads,
        long stride,
        StreamTracking tracking,
        int rowLimit,
        int taskConcurrency
    ) {
        return discoverCsvSplits(
            payloads,
            stride,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            tracking,
            Settings.EMPTY,
            () -> false,
            Map.of(),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            true,
            rowLimit,
            taskConcurrency
        );
    }

    private static SplitDiscoveryResult discoverLimitedPlainCsv(
        Map<String, byte[]> payloads,
        long stride,
        StreamTracking tracking,
        int rowLimit
    ) {
        return discoverLimitedPlainCsv(payloads, stride, tracking, rowLimit, 0);
    }

    private static SplitDiscoveryResult discoverLimitedPlainCsv(
        Map<String, byte[]> payloads,
        long stride,
        StreamTracking tracking,
        int rowLimit,
        int taskConcurrency
    ) {
        return discoverCsvSplits(
            payloads,
            stride,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            tracking,
            Settings.EMPTY,
            () -> false,
            Map.of("mode", "plain"),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            true,
            rowLimit,
            taskConcurrency
        );
    }

    private static SplitDiscoveryResult discoverLimitedNdjson(
        Map<String, byte[]> payloads,
        long stride,
        StreamTracking tracking,
        int rowLimit
    ) {
        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy("ndjson", (s, bf) -> new NdJsonFormatReader(s, bf, null), Settings.EMPTY, null);
        formatRegistry.registerExtension(".ndjson", "ndjson");
        formatRegistry.byName("ndjson");
        FileSplitProvider provider = new FileSplitProvider(
            stride,
            new DecompressionCodecRegistry(),
            createMultiFileStorageRegistry(payloads, tracking),
            formatRegistry,
            Settings.EMPTY,
            EsExecutors.DIRECT_EXECUTOR_SERVICE
        );
        List<StorageEntry> entries = new ArrayList<>();
        for (String objectName : new TreeSet<>(payloads.keySet())) {
            entries.add(new StorageEntry(StoragePath.of("s3://b/" + objectName), payloads.get(objectName).length, Instant.EPOCH));
        }
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            GlobExpander.fileListOf(entries, "s3://b/*.ndjson"),
            Map.of(),
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            ExternalSchema.EMPTY,
            null,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE,
            Set.of(),
            null,
            rowLimit,
            null
        );
        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        provider.discoverSplitsAsync(ctx, EsExecutors.DIRECT_EXECUTOR_SERVICE, future);
        return future.actionGet(30, TimeUnit.SECONDS);
    }

    private static ExternalRelation demandRelation() {
        List<Attribute> output = List.of(fieldAttr("year"));
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(
            ExternalSchema.fieldsOf(output),
            "csv",
            "s3://b/*.csv",
            null,
            null,
            Map.of(),
            Map.of()
        );
        return new ExternalRelation(SRC, "s3://b/*.csv", metadata, output, FileList.UNRESOLVED, Map.of());
    }

    private static int demandFrom(LogicalPlan fragment) {
        List<SplitDiscoveryPhase.GuardedRelation> guarded = SplitDiscoveryPhase.guardedRelations(fragment);
        assertEquals(1, guarded.size());
        return guarded.get(0).rowLimit();
    }

    /**
     * Demand-truncated files still start at byte 0, so {@code FIRST_SPLIT_KEY} stays on the leading
     * cut (AESOF stamps a CSV header only there) and {@code LAST_SPLIT_KEY} on the tail-to-EOF cut.
     */
    private static void assertLimitedSplitsCoverFile(List<ExternalSplit> splits, long fileLength) {
        assertThat(splits.size(), greaterThan(0));
        long expected = 0;
        for (int i = 0; i < splits.size(); i++) {
            FileSplit fileSplit = (FileSplit) splits.get(i);
            assertEquals("splits must be contiguous", expected, fileSplit.offset());
            assertThat(fileSplit.length(), greaterThan(0L));
            expected += fileSplit.length();
            if (i == 0) {
                assertEquals("true", fileSplit.config().get(FileSplitProvider.FIRST_SPLIT_KEY));
            }
            if (i == splits.size() - 1) {
                assertEquals("true", fileSplit.config().get(FileSplitProvider.LAST_SPLIT_KEY));
                assertEquals("the last split runs to EOF", fileLength, fileSplit.offset() + fileSplit.length());
            }
        }
        assertEquals(fileLength, expected);
    }

    private static byte[] repeatingCsv(long minBytes) {
        return repeatingLines("0,value\n", minBytes);
    }

    private static byte[] repeatingLines(String line, long minBytes) {
        StringBuilder sb = new StringBuilder();
        while (sb.length() < minBytes) {
            sb.append(line);
        }
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * What leaves a file with no usable boundary is a property of the dataset, not of the file: records wider than
     * the probe window make every file of a scan unsplittable at once. It is logged once, with the count and an
     * example, rather than once per file, which for a scan of many files would bury the node log.
     */
    public void testUnsplittableFilesAreLoggedOncePerQuery() {
        long stride = 2 * CSV_MIN_SEGMENT_BYTES;
        byte[] payload = oneRecordSpanning(8 * stride);
        Map<String, byte[]> payloads = new HashMap<>();
        for (int i = 0; i < 3; i++) {
            payloads.put("long-lines-" + i + ".csv", payload);
        }

        List<ExternalSplit> splits = withSplitLog(
            () -> discoverPlainCsvSplits(payloads, stride, null, null),
            new LoggedOnce("[3] file(s) were cut into fewer splits than a [" + ByteSizeValue.ofBytes(stride) + "] split size gives, *")
        );

        assertEquals("each file with no usable boundary is read whole", payloads.size(), splits.size());
    }

    /**
     * A partial shortfall, which is the case the count in the log line exists for: most offsets resolve and some
     * do not, so the file is cut into fewer pieces than asked for while still being cut. Nothing about the splits
     * says so, which is why it is logged rather than left for whoever looks into a slow query to infer.
     */
    public void testAPartialShortfallIsLoggedEvenThoughTheFileStillSplits() {
        long stride = 2 * CSV_MIN_SEGMENT_BYTES;
        // One record longer than a probe window, so the offset inside it finds nothing while the offsets over the
        // short rows either side of it resolve normally.
        StringBuilder csv = new StringBuilder();
        while (csv.length() < 2 * stride) {
            csv.append("a,b,c\n");
        }
        csv.append("z".repeat(Math.toIntExact(2 * stride))).append('\n');
        while (csv.length() < 8 * stride) {
            csv.append("a,b,c\n");
        }
        byte[] payload = csv.toString().getBytes(StandardCharsets.UTF_8);

        List<ExternalSplit> splits = withSplitLog(
            () -> discoverPlainCsvSplits(Map.of("one-long-row.csv", payload), stride, null, null),
            shortfallLogged(
                "[1] file(s) were cut into fewer splits than a ["
                    + ByteSizeValue.ofBytes(stride)
                    + "] split size gives, [0] of them into a single split (* of * probe offsets found no record boundary); "
                    + "e.g. [*one-long-row.csv] (*); the query may run slower"
            )
        );

        assertThat("the file must still be cut at the offsets that did resolve", splits.size(), greaterThan(1));
    }

    /**
     * The bytes a probe may read are the dataset's to set. A file whose records are wider than the window loses
     * every offset and is read whole; the same file, cut the same way with a raised {@code split_probe_window},
     * resolves all of them. Nothing else about the query differs between the two, so the window is the only
     * thing that can have recovered the splits.
     */
    public void testARaisedSplitProbeWindowRecoversTheOffsetsANarrowOneLoses() {
        long stride = 2 * CSV_MIN_SEGMENT_BYTES;
        int recordBytes = 512 * 1024;
        StringBuilder csv = new StringBuilder();
        while (csv.length() < 4 * stride) {
            csv.append("z".repeat(recordBytes - 1)).append('\n');
        }
        byte[] payload = csv.toString().getBytes(StandardCharsets.UTF_8);
        Map<String, byte[]> payloads = Map.of("wide-records.csv", payload);
        int offsetCount = RecordBoundaryProbe.stridedPositions(payload.length, stride, CSV_MIN_SEGMENT_BYTES).size();
        assertThat("the file must offer several offsets to probe", offsetCount, greaterThan(2));

        List<ExternalSplit> atNarrowWindow = withSplitLog(
            () -> discoverPlainCsvSplitsWithConfig(
                payloads,
                stride,
                Map.of(FileSplitProvider.CONFIG_SPLIT_PROBE_WINDOW, recordBytes / 4 + "b")
            ),
            shortfallLogged("[1] file(s) were cut into fewer splits than a [*] split size gives, [1] of them into a single split *")
        );

        assertEquals("a window narrower than the records leaves no boundary to cut at", 1, atNarrowWindow.size());

        List<ExternalSplit> atRaisedWindow = withSplitLog(
            () -> discoverPlainCsvSplitsWithConfig(payloads, stride, Map.of(FileSplitProvider.CONFIG_SPLIT_PROBE_WINDOW, stride + "b")),
            nothingLogged("the raised window lost nothing to report")
        );

        assertEquals("a window as wide as the stride resolves every offset", offsetCount + 1, atRaisedWindow.size());
    }

    /**
     * Raising {@code max_split_probes} cannot cost a file its splits. The count and {@code split_probe_window}
     * are independent: more probes means more offsets at the same window each, so the file is cut finer rather
     * than losing the boundaries the coarser cut found. Deriving each window by dividing a total between the
     * offsets would invert that, narrowing every window as the count rose until records this wide resolved
     * nowhere and the file came back as one whole-file split.
     */
    public void testARaisedMaxSplitProbesCannotCostSplitsWhenRecordsOutrunTheDefaultWindow() {
        long stride = 2 * CSV_MIN_SEGMENT_BYTES;
        int recordBytes = 512 * 1024;
        int lowCount = 4;
        int raisedCount = 8;
        long probeWindow = 2 * CSV_MIN_SEGMENT_BYTES;
        StringBuilder csv = new StringBuilder();
        while (csv.length() < raisedCount * stride) {
            csv.append("z".repeat(recordBytes - 1)).append('\n');
        }
        byte[] payload = csv.toString().getBytes(StandardCharsets.UTF_8);
        Map<String, byte[]> payloads = Map.of("wide-records.csv", payload);
        assertThat(
            "the records must outrun the default window, or the window under test is not the point",
            (long) recordBytes,
            greaterThan(RecordBoundaryProbe.DEFAULT_SPLIT_PROBE_WINDOW)
        );

        long widenedStride = Math.ceilDiv(payload.length, lowCount);
        int offsetsAtLowCount = RecordBoundaryProbe.stridedPositions(payload.length, widenedStride, CSV_MIN_SEGMENT_BYTES).size();
        int offsetsAtRaisedCount = RecordBoundaryProbe.stridedPositions(payload.length, stride, CSV_MIN_SEGMENT_BYTES).size();
        assertThat("the raised count must buy more offsets than the low one", offsetsAtRaisedCount, greaterThan(offsetsAtLowCount));
        // The window a divided total would leave each offset at the raised count, which is what such an
        // arithmetic would have to reach for these records to resolve at all.
        assertThat(
            "and the records must outrun what dividing this window between them would leave",
            (long) recordBytes,
            greaterThan(probeWindow / offsetsAtRaisedCount)
        );

        List<ExternalSplit> atLowCount = discoverPlainCsvSplitsWithConfig(
            payloads,
            stride,
            Map.of(
                FileSplitProvider.CONFIG_SPLIT_PROBE_WINDOW,
                probeWindow + "b",
                FileSplitProvider.CONFIG_MAX_SPLIT_PROBES,
                Integer.toString(lowCount)
            )
        );
        assertEquals("the low count is cut at the stride it was widened to", offsetsAtLowCount + 1, atLowCount.size());

        // The raised count neither widens the stride nor loses an offset, so it has nothing to log.
        List<ExternalSplit> atRaisedCount = withSplitLog(
            () -> discoverPlainCsvSplitsWithConfig(
                payloads,
                stride,
                Map.of(
                    FileSplitProvider.CONFIG_SPLIT_PROBE_WINDOW,
                    probeWindow + "b",
                    FileSplitProvider.CONFIG_MAX_SPLIT_PROBES,
                    Integer.toString(raisedCount)
                )
            ),
            nothingLogged("the raised count has nothing to report")
        );

        assertThat("raising the count must not cost splits", atRaisedCount.size(), greaterThanOrEqualTo(atLowCount.size()));
        assertEquals("it must buy the finer cut it asked for", offsetsAtRaisedCount + 1, atRaisedCount.size());
        assertThat("which is strictly more splits, not a file collapsed to one", atRaisedCount.size(), greaterThan(1));
    }

    /**
     * A dataset that raises {@code max_split_probes} is cut at the stride it asked for, where the default count
     * would have widened it. The count bounds the reads a query issues rather than what it may correctly do, so
     * a dataset that can afford more of them says so and gets the finer cut.
     */
    public void testARaisedMaxSplitProbesHonoursAStrideTheDefaultWouldWiden() {
        byte[] payload = delimitedPayload("a,b,c\n");
        Map<String, byte[]> payloads = Map.of("swarm.csv", payload);
        long stride = payload.length / (4 * FileSplitProvider.DEFAULT_MAX_SPLIT_PROBES);
        int raisedCount = 8 * FileSplitProvider.DEFAULT_MAX_SPLIT_PROBES;
        int probes = RecordBoundaryProbe.stridedPositions(payload.length, stride, CSV_MIN_SEGMENT_BYTES).size();
        assertThat(
            "the stride under test must ask for more probes than the default allows",
            probes,
            greaterThan(FileSplitProvider.DEFAULT_MAX_SPLIT_PROBES)
        );
        assertThat("and for no more than the raised count allows", probes, lessThanOrEqualTo(raisedCount));

        List<ExternalSplit> splits = withSplitLog(
            () -> discoverPlainCsvSplitsWithConfig(
                payloads,
                stride,
                Map.of(FileSplitProvider.CONFIG_MAX_SPLIT_PROBES, Integer.toString(raisedCount))
            ),
            nothingLogged("the raised count left the requested stride alone")
        );

        assertEquals("the file must be cut at the stride asked for", probes + 1, splits.size());
    }

    /**
     * A file that loses one offset of a dozen is not logged. The shortfall is real but costs a percent or two of
     * the query's parallelism, and a line that fires at that size is one people stop reading, which is the one
     * thing it cannot afford: the same sentence has to still be worth reading when the file was cut into nothing
     * at all.
     */
    public void testASingleLostOffsetAmongManyIsNotLogged() throws IOException {
        long stride = 256 * 1024;
        String fillerRow = "a,b,c\n";
        // The offset the long record is built to swallow, far enough into the file that plenty of others resolve.
        long swallowedOffset = 8 * stride;

        StringBuilder csv = new StringBuilder();
        while (csv.length() + fillerRow.length() <= swallowedOffset - fillerRow.length()) {
            csv.append(fillerRow);
        }
        long recordStart = csv.length();
        assertThat("the long record must begin before the offset it swallows", recordStart, lessThan(swallowedOffset));
        // Long enough to outrun the window at that offset, short enough that the next offset finds its terminator
        // and resolves there: exactly one offset loses its split.
        long recordBytes = swallowedOffset + stride - recordStart + 64;
        csv.append("z".repeat(Math.toIntExact(recordBytes - 1))).append('\n');
        long recordEnd = csv.length();
        while (csv.length() < 16 * stride) {
            csv.append(fillerRow);
        }
        byte[] payload = csv.toString().getBytes(StandardCharsets.UTF_8);
        assertThat("the long record must end past the window of the offset it swallows", recordEnd, greaterThan(swallowedOffset + stride));

        // The loss has to be there for its absence from the log to mean anything, and the splits cannot show
        // it: the offset past the swallowed one resolves to the record's end, so that boundary is in the split set
        // either way. The per-offset outcomes are where one lost offset is visible.
        List<Long> positions = RecordBoundaryProbe.stridedPositions(payload.length, stride, CSV_MIN_SEGMENT_BYTES);
        assertThat("the file must offer enough offsets for one loss to be a small share", positions.size(), greaterThan(10));
        long missing = RecordBoundaryProbe.stridedOutcomes(
            stridedSplitter(),
            createInMemoryStorageObject(payload, StoragePath.of("mem://one-long-row.csv")),
            payload.length,
            positions,
            CSV_MIN_SEGMENT_BYTES,
            stride,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            RecordBoundaryProbe.DEFAULT_SPLIT_PROBE_WINDOW,
            () -> false
        ).stream().filter(outcome -> outcome.kind() == RecordBoundaryProbe.Outcome.Kind.NONE).count();
        assertEquals("exactly the offset inside the long record must find nothing", 1, missing);

        List<ExternalSplit> splits = withSplitLog(
            () -> discoverPlainCsvSplits(Map.of("one-long-row.csv", payload), stride, null, null),
            nothingLogged("a loss this size is below the floor")
        );

        assertThat("the file must still be cut at the offsets that did resolve", splits.size(), greaterThan(5));
    }

    /**
     * A quoted CSV whose sequential walk gives up with file left to cut. The walk cannot skip the record it
     * cannot get past, so everything after it goes uncut, and the splits themselves say no more about that than
     * they do about a strided file that lost offsets. A walked file probes no offsets, so the line it logs leaves
     * the offset tally out rather than reporting none of none.
     */
    public void testASequentialWalkThatGivesUpIsLogged() {
        long stride = 2 * CSV_MIN_SEGMENT_BYTES;
        // Quoted rows, an embedded newline in each so the file can only be walked, for the first stride. Then a
        // run with no terminator at all: past the offset that lands in it there is no record start left to prove.
        StringBuilder csv = new StringBuilder();
        while (csv.length() < stride) {
            csv.append("a,\"b\nb\",c\n");
        }
        csv.append("z".repeat(Math.toIntExact(3 * stride)));
        byte[] payload = csv.toString().getBytes(StandardCharsets.UTF_8);

        List<ExternalSplit> splits = withSplitLog(
            () -> discoverCsvSplits(
                Map.of("unterminated-tail.csv", payload),
                stride,
                null,
                null,
                Settings.EMPTY,
                () -> false,
                Map.of("multiline_fields", true)
            ),
            // No probe offset tally between the count and the example.
            shortfallLogged(
                "[1] file(s) were cut into fewer splits than a ["
                    + ByteSizeValue.ofBytes(stride)
                    + "] split size gives, [0] of them into a single split; e.g. [*unterminated-tail.csv] (*); the query may run slower"
            )
        );

        assertThat("the file must still be cut where the walk did reach", splits.size(), greaterThan(1));
    }

    /**
     * A query whose lost files were cut both ways, which a glob spanning formats gets: the quoted CSV is walked
     * and the NDJSON is probed. Both are counted in the one line, and the probe offset tally covers the probed
     * file only.
     */
    public void testAQueryLosingBothProbedAndWalkedFilesLogsBoth() {
        long stride = 2 * CSV_MIN_SEGMENT_BYTES;

        // Quoted rows with an embedded newline so the file can only be walked, then a run with no terminator at
        // all: past the offset landing in it there is no record start left to prove.
        StringBuilder quoted = new StringBuilder();
        while (quoted.length() < stride) {
            quoted.append("a,\"b\nb\",c\n");
        }
        quoted.append("z".repeat(Math.toIntExact(3 * stride)));

        Map<String, byte[]> payloads = Map.of(
            "quoted.csv",
            quoted.toString().getBytes(StandardCharsets.UTF_8),
            // One record from end to end, so every probe of it comes back empty.
            "one-record.ndjson",
            oneRecordSpanning(4 * stride)
        );

        List<ExternalSplit> splits = withSplitLog(
            () -> discoverMixedFormatSplits(payloads, stride),
            shortfallLogged(
                "[2] file(s) were cut into fewer splits than a [*] split size gives, [*] of them into a single split (* probe offsets *"
            )
        );

        assertThat("both files must still yield splits", splits.size(), greaterThanOrEqualTo(2));
    }

    /**
     * A query that has already raised both dataset keys past the record cap, which then bounds every probe read,
     * so a record wider than the cap leaves the file with no boundary to cut at.
     */
    public void testARecordCapBelowTheDatasetKeysBoundsEveryProbe() {
        int maxRecordBytes = Math.toIntExact(CSV_MIN_SEGMENT_BYTES);
        long stride = 2 * CSV_MIN_SEGMENT_BYTES;
        long probeWindow = 2 * CSV_MIN_SEGMENT_BYTES;
        byte[] payload = oneRecordSpanning(8 * stride);

        List<ExternalSplit> splits = withSplitLog(
            () -> discoverPlainCsvSplitsWithConfig(
                Map.of("one-record.csv", payload),
                stride,
                Map.of(FileSplitProvider.CONFIG_SPLIT_PROBE_WINDOW, probeWindow + "b"),
                maxRecordBytes
            ),
            shortfallLogged("[1] file(s) were cut into fewer splits than a [*] split size gives, [1] of them into a single split (*")
        );

        assertEquals("a cap narrower than the record leaves no boundary to cut at", 1, splits.size());
    }

    /**
     * The probe budget error names both keys, the ceiling, and the widest window the given probe count leaves.
     */
    public void testAProbeBudgetOverTheCeilingNamesTheWidestWindow() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> FileSplitProvider.validateProbeBudget(ByteSizeValue.ofMb(8).getBytes(), 1024)
        );
        assertEquals(
            "[split_probe_window] of [8mb] times [max_split_probes] of [1024] exceeds [4gb]; "
                + "lower either (at [1024] probes the window can be at most [4mb])",
            e.getMessage()
        );
    }

    /** Runs {@code action} and asserts what {@link FileSplitProvider} logged while it ran. */
    private static <T> T withSplitLog(Supplier<T> action, MockLog.LoggingExpectation... expectations) {
        try (MockLog mockLog = MockLog.capture(FileSplitProvider.class)) {
            for (MockLog.LoggingExpectation expectation : expectations) {
                mockLog.addExpectation(expectation);
            }
            T result = action.get();
            mockLog.assertAllExpectationsMatched();
            return result;
        }
    }

    /** The split shortfall line, matched as a {@code *} wildcard pattern. */
    private static MockLog.LoggingExpectation shortfallLogged(String pattern) {
        return new MockLog.SeenEventExpectation("split shortfall", FileSplitProvider.class.getCanonicalName(), Level.WARN, pattern);
    }

    /**
     * A {@link FileSplitProvider} WARN line matching {@code pattern} logged exactly once. {@link MockLog.SeenEventExpectation}
     * is satisfied by the first match and does not count, so it cannot tell one line from one per file.
     */
    private static final class LoggedOnce implements MockLog.LoggingExpectation {
        private final String pattern;
        private final AtomicInteger seen = new AtomicInteger();

        LoggedOnce(String pattern) {
            this.pattern = pattern;
        }

        @Override
        public void match(LogEvent event) {
            if (event.getLevel().equals(Level.WARN)
                && event.getLoggerName().equals(FileSplitProvider.class.getCanonicalName())
                && Regex.simpleMatch(pattern, event.getMessage().getFormattedMessage())) {
                seen.incrementAndGet();
            }
        }

        @Override
        public void assertMatched() {
            assertEquals("times [" + pattern + "] was logged", 1, seen.get());
        }
    }

    /** The line logged when the probe budget widened the requested split size. */
    private static MockLog.LoggingExpectation widenedLogged(long requestedStride, long widenedStride, long probedBytes) {
        return new MockLog.SeenEventExpectation(
            "widened split size",
            FileSplitProvider.class.getCanonicalName(),
            Level.WARN,
            "[target_split_size] of ["
                + ByteSizeValue.ofBytes(requestedStride)
                + "] raised to ["
                + ByteSizeValue.ofBytes(widenedStride)
                + "] to stay within [max_split_probes] of ["
                + FileSplitProvider.DEFAULT_MAX_SPLIT_PROBES
                + "] over ["
                + ByteSizeValue.ofBytes(probedBytes)
                + "] of files"
        );
    }

    private static MockLog.LoggingExpectation nothingLogged(String reason) {
        return new MockLog.UnseenEventExpectation(reason, FileSplitProvider.class.getCanonicalName(), Level.WARN, "*");
    }

    /** A payload of {@code length} bytes that is one record from end to end: no terminator until the final byte. */
    private static byte[] oneRecordSpanning(long length) {
        byte[] payload = new byte[Math.toIntExact(length)];
        Arrays.fill(payload, (byte) 'y');
        payload[payload.length - 1] = '\n';
        return payload;
    }

    /**
     * A file just over one stride whose only probe finds a newline too close to EOF is read whole, which is the
     * intended cut, not a missing boundary, so nothing is logged about it.
     */
    public void testAFileWhoseOnlyFoundBoundaryLeavesAShortTailIsReadWholeWithoutLogging() {
        long stride = CSV_MIN_SEGMENT_BYTES;
        byte[] row = "a,b,c\n".getBytes(StandardCharsets.UTF_8);
        byte[] payload = new byte[Math.toIntExact(stride + CSV_MIN_SEGMENT_BYTES)];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = row[i % row.length];
        }
        assertEquals(
            "the file must offer exactly one probe, at the stride",
            1,
            RecordBoundaryProbe.stridedPositions(payload.length, stride, CSV_MIN_SEGMENT_BYTES).size()
        );

        List<ExternalSplit> splits = withSplitLog(
            () -> discoverPlainCsvSplits(Map.of("just-over-one-stride.csv", payload), stride, null, null),
            nothingLogged("a short leftover after a found boundary is not a missing boundary")
        );

        assertEquals("a file barely over one stride is read whole", 1, splits.size());
    }

    /**
     * A small target split size splits at its own offsets. The probe window is capped at the stride, which is
     * what keeps one probe's window from reaching into the next offset, so a caller asking for small splits gets
     * them with correspondingly small probes rather than being rounded up to some fixed read size.
     */
    public void testASmallTargetStrideIsHonoured() {
        long stride = 64 * 1024;
        long widerStride = 256 * 1024;
        Map<String, byte[]> payloads = Map.of("tiny-stride.csv", delimitedPayload("a,b,c\n"));
        byte[] payload = payloads.get("tiny-stride.csv");

        List<ExternalSplit> splits = discoverPlainCsvSplits(payloads, stride, null, null);
        List<ExternalSplit> atWiderStride = discoverPlainCsvSplits(payloads, widerStride, null, null);

        // Every offset resolves, so the split count is the offset count plus the file start.
        int probes = RecordBoundaryProbe.stridedPositions(payload.length, stride, CSV_MIN_SEGMENT_BYTES).size();
        assertEquals("a small stride must split at its own offsets", probes + 1, splits.size());
        assertThat("and into more splits than a wider stride would give", splits.size(), greaterThan(atWiderStride.size()));
        for (int i = 0; i < splits.size() - 1; i++) {
            FileSplit split = (FileSplit) splits.get(i);
            // A boundary sits at most one record past its offset, so every split but the last is one stride long
            // give or take a record.
            assertThat("split " + i + " must be about one stride long", split.length(), lessThan(stride + 64));
        }
    }

    /**
     * A stride small enough to ask for more record-boundary probes than the budget is widened to the stride
     * that spends exactly the budget, and the file is cut at that. Every offset of a strided file is
     * materialized before any read and each becomes a probe task, a queued listener and a blocking ranged read
     * after that, so an extreme target split size would otherwise cost planning latency and planning-time heap
     * for splits too small to pay for either. The widening is not what the dataset asked for, so it is logged.
     */
    public void testATargetStrideAskingForTooManyProbesIsWidened() {
        byte[] payload = delimitedPayload("a,b,c\n");
        Map<String, byte[]> payloads = Map.of("swarm.csv", payload);
        long stride = payload.length / (4 * FileSplitProvider.DEFAULT_MAX_SPLIT_PROBES);
        assertThat("the stride under test must be usable at all", stride, greaterThan(0L));
        assertThat(
            "the stride under test must ask for more probes than the budget",
            RecordBoundaryProbe.stridedPositions(payload.length, stride, CSV_MIN_SEGMENT_BYTES).size(),
            greaterThan(FileSplitProvider.DEFAULT_MAX_SPLIT_PROBES)
        );

        long widened = Math.ceilDiv(payload.length, FileSplitProvider.DEFAULT_MAX_SPLIT_PROBES);
        List<ExternalSplit> splits = withSplitLog(
            () -> discoverPlainCsvSplits(payloads, stride, null, null),
            widenedLogged(stride, widened, payload.length)
        );

        int probes = RecordBoundaryProbe.stridedPositions(payload.length, widened, CSV_MIN_SEGMENT_BYTES).size();
        assertEquals("the file must be cut at the widened stride, not the requested one", probes + 1, splits.size());
        assertThat(probes, lessThanOrEqualTo(FileSplitProvider.DEFAULT_MAX_SPLIT_PROBES));
    }

    /**
     * The budget is spent by the query, not by each file on its own: a stride that asks for a modest number of
     * probes per file still asks for more than the budget once enough files want it, and every file's probes go
     * into one batch. A ceiling that each file passed separately would let the count be multiplied by the file
     * count, which is the same unbounded batch it was meant to prevent.
     */
    public void testAStrideAskingForTooManyProbesAcrossFilesIsWidened() {
        byte[] payload = delimitedPayload("a,b,c\n");
        Map<String, byte[]> payloads = new HashMap<>();
        for (int i = 0; i < 4; i++) {
            payloads.put("swarm-" + i + ".csv", payload);
        }
        long stride = payload.length / (FileSplitProvider.DEFAULT_MAX_SPLIT_PROBES / 2);
        int probesPerFile = RecordBoundaryProbe.stridedPositions(payload.length, stride, CSV_MIN_SEGMENT_BYTES).size();
        assertThat(
            "no single file may reach the budget, or this would pass on a per-file ceiling too",
            probesPerFile,
            lessThan(FileSplitProvider.DEFAULT_MAX_SPLIT_PROBES)
        );
        assertThat(
            "but the files together must ask for more than it",
            probesPerFile * payloads.size(),
            greaterThan(FileSplitProvider.DEFAULT_MAX_SPLIT_PROBES)
        );

        // Serial discovery, so the overlap latch of one is satisfied by the first stream and never delays a probe.
        StreamTracking tracking = new StreamTracking(1);
        long widened = Math.ceilDiv((long) payload.length * payloads.size(), FileSplitProvider.DEFAULT_MAX_SPLIT_PROBES);
        List<ExternalSplit> splits = withSplitLog(
            () -> discoverPlainCsvSplits(payloads, stride, null, tracking),
            widenedLogged(stride, widened, (long) payload.length * payloads.size())
        );

        int probesPerWidenedFile = RecordBoundaryProbe.stridedPositions(payload.length, widened, CSV_MIN_SEGMENT_BYTES).size();
        assertEquals(
            "every file must be cut at the stride the whole query was widened to",
            payloads.size() * (probesPerWidenedFile + 1),
            splits.size()
        );
        // A plain CSV file needs no planning read, so every stream this discovery opened was a probe.
        assertThat(
            "and the probe reads they actually issued must be within the budget",
            tracking.opens.get(),
            lessThanOrEqualTo(FileSplitProvider.DEFAULT_MAX_SPLIT_PROBES)
        );
        assertEquals("one probe per split past each file's first", splits.size() - payloads.size(), tracking.opens.get());
    }

    /**
     * A query whose probes fit the budget is cut at exactly the size asked for, and logs nothing. The widening is
     * a last resort for a scan large enough to plan its way into trouble, so an ordinary one must not pay for it,
     * nor be reported against a limit it never came near.
     */
    public void testAQueryWithinTheProbeBudgetIsNotWidened() {
        byte[] payload = delimitedPayload("a,b,c\n");
        Map<String, byte[]> payloads = Map.of("modest.csv", payload);
        long stride = 256 * 1024;
        assertThat(
            "the stride under test must ask for fewer probes than the budget",
            RecordBoundaryProbe.stridedPositions(payload.length, stride, CSV_MIN_SEGMENT_BYTES).size(),
            lessThan(FileSplitProvider.DEFAULT_MAX_SPLIT_PROBES)
        );

        List<ExternalSplit> splits = withSplitLog(
            () -> discoverPlainCsvSplits(payloads, stride, null, null),
            nothingLogged("the requested stride was not overridden")
        );

        int probes = RecordBoundaryProbe.stridedPositions(payload.length, stride, CSV_MIN_SEGMENT_BYTES).size();
        assertEquals("the file must be cut at the size asked for", probes + 1, splits.size());
    }

    /**
     * The budget is shared between the files that will be probed, and a file of an extension that cannot be
     * newline macro-split is not one of them however large it is. Counting its bytes would widen the stride of
     * the files that are probed, cutting them coarser to pay for probes nobody issues.
     */
    public void testAnUnsplittableExtensionDoesNotDrawOnTheProbeBudget() {
        byte[] csv = delimitedPayload("a,b,c\n");
        // Large enough that its bytes alone would widen the stride, were they counted.
        byte[] opaque = new byte[csv.length * 4];
        long stride = csv.length / (FileSplitProvider.DEFAULT_MAX_SPLIT_PROBES / 2);

        Map<String, byte[]> alone = Map.of("data.csv", csv);
        Map<String, byte[]> withOpaqueFile = new HashMap<>(alone);
        withOpaqueFile.put("blob.dat", opaque);

        List<ExternalSplit> aloneSplits = discoverPlainCsvSplits(alone, stride, null, null);
        List<ExternalSplit> withOpaqueSplits = discoverPlainCsvSplits(withOpaqueFile, stride, null, null);

        assertEquals("the unsplittable file must be read whole", aloneSplits.size() + 1, withOpaqueSplits.size());
        assertEquals(
            "and the CSV file must be cut exactly as it was without it",
            describe(aloneSplits),
            describe(withOpaqueSplits).stream().filter(s -> s.contains("data.csv")).toList()
        );
    }

    /**
     * The proven walk a quoted CSV needs is bounded by the same budget as the strided one. It resumes a stride
     * past each boundary it finds, so the stride caps its boundary count the same way, and it costs more per
     * boundary than a strided probe does: its reads are sequential, each one waiting on the one before it.
     */
    public void testTheProvenWalkIsAlsoBoundedByTheProbeBudget() {
        String quotedLine = "1,\"embedded\nnewline\",\"has \"\"quote\"\"\"\n";
        long stride = 1024;

        List<ExternalSplit> splits = discoverRealDelimitedSplits(
            Map.of(),
            "quoted.csv",
            ".csv",
            CsvFormatOptions.DEFAULT,
            quotedLine,
            stride
        );

        assertThat("the file must still be macro-split", splits.size(), greaterThan(1));
        // The file start begins a split without being probed for, so the walk spends one probe per split past the
        // first. Comparing the split count itself against the budget would allow one probe over it.
        assertThat(
            "but into no more boundaries than the budget",
            splits.size() - 1,
            lessThanOrEqualTo(FileSplitProvider.DEFAULT_MAX_SPLIT_PROBES)
        );
    }

    /**
     * A file at or below the stride is cut into nothing and probed not at all, so it neither draws on the probe
     * budget nor is starved by it. The whole-file splits such files yield are bounded by the discovered-file
     * limit instead, which is what keeps a scan of many small files from having to widen anything. A file whose
     * length the listing did not carry reads as zero and takes the same path.
     */
    public void testSmallFilesNeitherProbeNorDrawOnTheBudget() {
        byte[] big = delimitedPayload("a,b,c\n");
        byte[] small = "a,b,c\n".getBytes(StandardCharsets.UTF_8);
        long stride = big.length / (FileSplitProvider.DEFAULT_MAX_SPLIT_PROBES / 2);

        Map<String, byte[]> alone = Map.of("big.csv", big);
        Map<String, byte[]> withSmallFiles = new HashMap<>(alone);
        for (int i = 0; i < 8; i++) {
            withSmallFiles.put("small-" + i + ".csv", small);
        }
        withSmallFiles.put("unsized.csv", new byte[0]);

        List<ExternalSplit> aloneSplits = discoverPlainCsvSplits(alone, stride, null, null);
        List<ExternalSplit> withSmallSplits = discoverPlainCsvSplits(withSmallFiles, stride, null, null);

        assertEquals(
            "the big file must be cut the same either way",
            aloneSplits.size() + withSmallFiles.size() - alone.size(),
            withSmallSplits.size()
        );
    }

    /**
     * A record too long for the probe window costs the one split its offset would have started, and no more: the
     * offsets past it are probed as usual and their boundaries stand, so the splits either side of the record
     * merge into one that spans it. Serial and concurrent discovery must agree, which they do because an offset's
     * outcome depends on nothing but its own read.
     */
    public void testARecordExceedingTheWindowMidFileCostsOnlyItsOwnSplit() throws Exception {
        // The window is the stride here, the default max record size being far above it.
        long stride = 512 * 1024;
        long longRowBytes = 3 * stride / 2;
        StringBuilder csv = new StringBuilder();
        // Normal rows up to half a stride short of the second stride offset, so the probe there falls inside the
        // long row that follows and finds no boundary within its window.
        while (csv.length() < 2 * stride - stride / 2) {
            csv.append("a,b,c\n");
        }
        long longRowStart = csv.length();
        csv.append("z".repeat(Math.toIntExact(longRowBytes))).append('\n');
        while (csv.length() < 8 * stride) {
            csv.append("a,b,c\n");
        }
        byte[] payload = csv.toString().getBytes(StandardCharsets.UTF_8);
        Map<String, byte[]> payloads = Map.of("mid-file.csv", payload);

        List<ExternalSplit> serial = discoverPlainCsvSplits(payloads, stride, null, null);
        ExecutorService executor = Executors.newFixedThreadPool(4);
        List<ExternalSplit> parallel;
        try {
            parallel = discoverPlainCsvSplits(payloads, stride, executor, null);
        } finally {
            executor.shutdown();
        }

        assertEquals("an offset's outcome must not depend on when it is probed", describe(serial), describe(parallel));
        // One offset lands inside the long row and yields nothing; the file start and the rest of the offsets each
        // start a split, so the long row costs exactly one of them.
        int probes = RecordBoundaryProbe.stridedPositions(payload.length, stride, CSV_MIN_SEGMENT_BYTES).size();
        assertEquals("only the offset inside the long record loses its split", probes, serial.size());
        FileSplit spanning = (FileSplit) serial.get(1);
        assertThat("one split must span the record no probe could split", spanning.offset(), lessThan(longRowStart));
        assertThat(spanning.offset() + spanning.length(), greaterThan(longRowStart + longRowBytes));
    }

    /**
     * Probe concurrency is a per-query budget, so more probes than the budget must not all be in flight at once.
     * The budget follows the node's blob-store concurrency, which is what actually limits open streams.
     */
    public void testProbesInFlightStayWithinTheConcurrencyBudget() throws Exception {
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        byte[] payload = delimitedPayload("a,b,c,d,e\n");
        // A 128 KiB stride over a ~3.5 MiB payload leaves far more probe offsets than the budget of 2.
        StreamTracking tracking = new StreamTracking(2);

        ExecutorService executor = Executors.newFixedThreadPool(8);
        try {
            discoverPlainCsvSplits(Map.of("wide.csv", payload), 128 * 1024, executor, tracking, settings);
        } finally {
            executor.shutdown();
        }

        assertThat("more probes than the budget must have run", tracking.opens.get(), greaterThan(2));
        assertEquals("in-flight probes must not exceed the budget", 2, tracking.peakInFlight.get());
    }

    /**
     * The budget covers the whole query, so probing several files together must not multiply it. Probing one file
     * at a time under its own budget would allow files times budget streams open at once, which is what pooling
     * every deferred file's offsets into one batch prevents.
     */
    public void testProbesOfDifferentFilesShareOneConcurrencyBudget() throws Exception {
        Settings budgetOfTwo = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        Map<String, byte[]> payloads = new HashMap<>();
        for (int file = 0; file < 4; file++) {
            payloads.put("f" + file + ".csv", delimitedPayload("a,b,c," + file + "\n"));
        }
        // A 128 KiB stride over ~3.5 MiB gives each file far more probe offsets than the budget of 2.
        StreamTracking tracking = new StreamTracking(2);

        ExecutorService executor = Executors.newFixedThreadPool(8);
        try {
            discoverPlainCsvSplits(payloads, 128 * 1024, executor, tracking, budgetOfTwo);
        } finally {
            executor.shutdown();
        }

        assertThat("every file must contribute probes", tracking.opens.get(), greaterThan(payloads.size() * 2));
        assertEquals("one budget across all files, not one per file", 2, tracking.peakInFlight.get());
    }

    /**
     * Planning a strided file reads nothing, so a cancel arriving while it runs is not seen by any read. It must be
     * seen between the phases instead: a cancelled query must not even dispatch its probes, let alone read.
     */
    public void testCancellationBetweenPlanningAndProbingDispatchesNoProbe() throws Exception {
        byte[] payload = delimitedPayload("a,b,c\n");
        StreamTracking tracking = new StreamTracking(1);
        // Planning hands out the file's storage object without reading it, which is the window under test.
        BooleanSupplier cancelOncePlanned = () -> tracking.objects.get() > 0;

        ExecutorService pool = Executors.newFixedThreadPool(2);
        AtomicInteger dispatched = new AtomicInteger();
        Executor countingExecutor = command -> {
            dispatched.incrementAndGet();
            pool.execute(command);
        };
        try {
            expectThrows(
                TaskCancelledException.class,
                () -> discoverPlainCsvSplits(
                    Map.of("planned.csv", payload),
                    256 * 1024,
                    countingExecutor,
                    tracking,
                    Settings.EMPTY,
                    cancelOncePlanned
                )
            );
        } finally {
            pool.shutdown();
        }
        // The single planned file is planned on the calling thread, so anything dispatched would be a probe.
        assertEquals("a cancelled query must not dispatch probes", 0, dispatched.get());
        assertEquals("a cancel seen before probing must not read", 0, tracking.opens.get());
    }

    /**
     * A cancel landing after the last probe has read is seen by no probe: each one checks before it opens its
     * stream and again after its scan, both of which are behind it. Discovery must therefore check once more when
     * the probe phase joins, rather than going on to build a split set the caller is about to discard.
     */
    public void testCancellationAfterTheLastProbeStillFailsDiscovery() {
        byte[] payload = delimitedPayload("a,b,c\n");
        long stride = 256 * 1024;
        StreamTracking tracking = new StreamTracking(1);
        int probes = RecordBoundaryProbe.stridedPositions(payload.length, stride, CSV_MIN_SEGMENT_BYTES).size();
        assertThat("the payload must offer offsets to probe", probes, greaterThan(0));
        // A probe releases its stream after making its own last cancellation check, so arming the cancel on the
        // final release puts it in the one window no probe can observe.
        BooleanSupplier cancelAfterTheLastProbe = () -> tracking.closes.get() >= probes;

        expectThrows(
            TaskCancelledException.class,
            () -> discoverPlainCsvSplits(Map.of("late.csv", payload), stride, null, tracking, Settings.EMPTY, cancelAfterTheLastProbe)
        );
        assertEquals("every probe must have run before the cancel was seen", probes, tracking.opens.get());
    }

    /**
     * A probe read that fails must fail the query. Probes run on other threads and each one only ever adds a
     * boundary, so an I/O error that did not travel back out of the gather would leave the file quietly split at
     * the boundaries the surviving probes happened to find.
     */
    public void testAFailedProbeReadFailsDiscovery() throws Exception {
        byte[] payload = delimitedPayload("a,b,c\n");
        // The first stream any probe opens fails; planning reads nothing, so no other read can be the first.
        StreamTracking tracking = new StreamTracking(1, 1);

        ExecutorService executor = Executors.newFixedThreadPool(4);
        RuntimeException failure;
        try {
            failure = expectThrows(
                RuntimeException.class,
                () -> discoverPlainCsvSplits(Map.of("broken.csv", payload), 256 * 1024, executor, tracking)
            );
        } finally {
            executor.shutdown();
        }

        assertNull("the read failure must not be chained to prevent caused_by leaks", failure.getCause());
        assertThat(failure.getMessage(), containsString("connection reset"));
    }

    /**
     * A cancel landing between two probes is seen by the next one before it opens a stream, so a query cancelled
     * part-way through a file's offsets fails rather than reading out the rest of them.
     */
    public void testCancellationBetweenProbesIsSeenBeforeTheNextRead() throws Exception {
        byte[] payload = delimitedPayload("a,b,c\n");
        StreamTracking tracking = new StreamTracking(1);
        // Cancelled once the first probe has finished with its stream, so the cancel lands between two probes
        // rather than inside one.
        BooleanSupplier cancelAfterFirstProbe = () -> tracking.closes.get() > 0;

        // A single thread makes the ordering deterministic: no second probe starts before the first one closes.
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            expectThrows(
                TaskCancelledException.class,
                () -> discoverPlainCsvSplits(
                    Map.of("cancelled.csv", payload),
                    256 * 1024,
                    executor,
                    tracking,
                    Settings.EMPTY,
                    cancelAfterFirstProbe
                )
            );
        } finally {
            executor.shutdown();
        }
        assertEquals("the probes after the cancel must not read", 1, tracking.opens.get());
    }

    /**
     * A cancel arriving once probing has started stops the query rather than reading out every remaining offset.
     */
    public void testCancellationDuringProbingAbortsDiscovery() throws Exception {
        byte[] payload = delimitedPayload("a,b,c\n");
        StreamTracking tracking = new StreamTracking(1);
        // Cancelled as soon as the first probe opens its stream, so the cancel lands inside the probe phase
        // rather than during planning.
        BooleanSupplier cancelOnFirstRead = () -> tracking.opens.get() > 0;

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            TaskCancelledException thrown = expectThrows(
                TaskCancelledException.class,
                () -> discoverPlainCsvSplits(
                    Map.of("cancelled.csv", payload),
                    256 * 1024,
                    executor,
                    tracking,
                    Settings.EMPTY,
                    cancelOnFirstRead
                )
            );
            assertEquals(RecordBoundaryProbe.CANCELLED_MESSAGE, thrown.getMessage());
        } finally {
            executor.shutdown();
        }
        assertEquals("discovery must stop at the probe that saw the cancel", 1, tracking.opens.get());
    }

    /**
     * Splits are emitted in file order even though only some files' boundaries are probed in the deferred phase:
     * a small file finishes during planning while a large one comes back later, and the large one's macro-splits
     * must still land in its file's position rather than after every planned file.
     */
    public void testSplitOrderFollowsFileOrderWhenOnlySomeFilesAreProbed() throws Exception {
        byte[] small = "x,y,z\n".repeat(4).getBytes(StandardCharsets.UTF_8);
        Map<String, byte[]> payloads = Map.of("a-small.csv", small, "b-large.csv", delimitedPayload("a,b,c\n"), "c-small.csv", small);

        ExecutorService executor = Executors.newFixedThreadPool(4);
        List<ExternalSplit> splits;
        try {
            splits = discoverPlainCsvSplits(payloads, CSV_MIN_SEGMENT_BYTES, executor, null);
        } finally {
            executor.shutdown();
        }

        List<String> objectOrder = new ArrayList<>();
        for (ExternalSplit split : splits) {
            String objectName = ((FileSplit) split).path().objectName();
            if (objectOrder.isEmpty() || objectOrder.get(objectOrder.size() - 1).equals(objectName) == false) {
                objectOrder.add(objectName);
            }
        }
        assertEquals(List.of("a-small.csv", "b-large.csv", "c-small.csv"), objectOrder);
        assertThat("the large file must contribute several macro-splits", splits.size(), greaterThan(3));
    }

    /** A plain-CSV payload of ~3.5 MiB: above two minimum segments, so it yields several macro-splits. */
    private static byte[] delimitedPayload(String lineContent) {
        StringBuilder sb = new StringBuilder();
        while (sb.length() < 3 * CSV_MIN_SEGMENT_BYTES + CSV_MIN_SEGMENT_BYTES / 2) {
            sb.append(lineContent);
        }
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    /** Offsets, lengths, and position stamps of a split list, in order: enough to tell two split sets apart. */
    private static List<String> describe(List<ExternalSplit> splits) {
        List<String> described = new ArrayList<>(splits.size());
        for (ExternalSplit split : splits) {
            FileSplit fileSplit = (FileSplit) split;
            described.add(
                fileSplit.path()
                    + "["
                    + fileSplit.offset()
                    + ","
                    + fileSplit.length()
                    + ",first="
                    + FileSplitProvider.isFirstInFile(fileSplit)
                    + ",last="
                    + FileSplitProvider.isLastInFile(fileSplit)
                    + "]"
            );
        }
        return described;
    }

    private static List<ExternalSplit> discoverPlainCsvSplits(
        Map<String, byte[]> payloads,
        long targetStrideBytes,
        @Nullable Executor executor,
        @Nullable StreamTracking tracking
    ) {
        return discoverPlainCsvSplits(payloads, targetStrideBytes, executor, tracking, Settings.EMPTY);
    }

    private static List<ExternalSplit> discoverPlainCsvSplits(
        Map<String, byte[]> payloads,
        long targetStrideBytes,
        @Nullable Executor executor,
        @Nullable StreamTracking tracking,
        Settings settings
    ) {
        return discoverPlainCsvSplits(payloads, targetStrideBytes, executor, tracking, settings, () -> false);
    }

    /**
     * Runs full split discovery over one or more plain-mode CSV files, optionally on an executor and against a
     * stream-tracking storage provider.
     */
    private static List<ExternalSplit> discoverPlainCsvSplits(
        Map<String, byte[]> payloads,
        long targetStrideBytes,
        @Nullable Executor executor,
        @Nullable StreamTracking tracking,
        Settings settings,
        BooleanSupplier isCancelled
    ) {
        return discoverCsvSplits(payloads, targetStrideBytes, executor, tracking, settings, isCancelled, Map.of("mode", "plain"));
    }

    /** As {@link #discoverPlainCsvSplits} but returns the full {@link SplitDiscoveryResult} to allow asserting {@code cpuNanos}. */
    private static SplitDiscoveryResult discoverPlainCsvSplitsResult(
        Map<String, byte[]> payloads,
        long targetStrideBytes,
        @Nullable Executor executor
    ) {
        return discoverCsvSplits(
            payloads,
            targetStrideBytes,
            executor,
            null,
            Settings.EMPTY,
            () -> false,
            Map.of("mode", "plain"),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            false
        );
    }

    /** As {@link #discoverPlainCsvSplitsResult} through production {@link FileSplitProvider#discoverSplitsAsync}. */
    private static SplitDiscoveryResult discoverPlainCsvSplitsAsyncResult(
        Map<String, byte[]> payloads,
        long targetStrideBytes,
        Executor executor
    ) {
        return discoverCsvSplits(
            payloads,
            targetStrideBytes,
            executor,
            null,
            Settings.EMPTY,
            () -> false,
            Map.of("mode", "plain"),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            true
        );
    }

    /** As {@link #discoverPlainCsvSplits}, with dataset keys of the caller's choosing alongside {@code mode=plain}. */
    private static List<ExternalSplit> discoverPlainCsvSplitsWithConfig(
        Map<String, byte[]> payloads,
        long targetStrideBytes,
        Map<String, Object> config
    ) {
        Map<String, Object> csvConfig = new HashMap<>(config);
        csvConfig.put("mode", "plain");
        return discoverCsvSplits(payloads, targetStrideBytes, null, null, Settings.EMPTY, () -> false, csvConfig);
    }

    /**
     * As {@link #discoverPlainCsvSplitsWithConfig}, with the query's record cap left to the caller so that a test
     * can put it below the dataset keys and make it the bound a probe's read stops at.
     */
    private static List<ExternalSplit> discoverPlainCsvSplitsWithConfig(
        Map<String, byte[]> payloads,
        long targetStrideBytes,
        Map<String, Object> config,
        int maxRecordBytes
    ) {
        Map<String, Object> csvConfig = new HashMap<>(config);
        csvConfig.put("mode", "plain");
        return discoverCsvSplits(payloads, targetStrideBytes, null, null, Settings.EMPTY, () -> false, csvConfig, maxRecordBytes).splits();
    }

    /**
     * As {@link #discoverPlainCsvSplits}, but with the CSV mode left to the caller: {@code mode=plain} takes the
     * strided probe path and the default (quoted) mode takes the sequential proven walk.
     */
    private static List<ExternalSplit> discoverCsvSplits(
        Map<String, byte[]> payloads,
        long targetStrideBytes,
        @Nullable Executor executor,
        @Nullable StreamTracking tracking,
        Settings settings,
        BooleanSupplier isCancelled,
        Map<String, Object> csvConfig
    ) {
        return discoverCsvSplits(
            payloads,
            targetStrideBytes,
            executor,
            tracking,
            settings,
            isCancelled,
            csvConfig,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES
        ).splits();
    }

    private static SplitDiscoveryResult discoverCsvSplits(
        Map<String, byte[]> payloads,
        long targetStrideBytes,
        @Nullable Executor executor,
        @Nullable StreamTracking tracking,
        Settings settings,
        BooleanSupplier isCancelled,
        Map<String, Object> csvConfig,
        int maxRecordBytes
    ) {
        return discoverCsvSplits(payloads, targetStrideBytes, executor, tracking, settings, isCancelled, csvConfig, maxRecordBytes, false);
    }

    private static SplitDiscoveryResult discoverCsvSplits(
        Map<String, byte[]> payloads,
        long targetStrideBytes,
        @Nullable Executor executor,
        @Nullable StreamTracking tracking,
        Settings settings,
        BooleanSupplier isCancelled,
        Map<String, Object> csvConfig,
        int maxRecordBytes,
        boolean async
    ) {
        return discoverCsvSplits(
            payloads,
            targetStrideBytes,
            executor,
            tracking,
            settings,
            isCancelled,
            csvConfig,
            maxRecordBytes,
            async,
            FormatReader.NO_LIMIT
        );
    }

    private static SplitDiscoveryResult discoverCsvSplits(
        Map<String, byte[]> payloads,
        long targetStrideBytes,
        @Nullable Executor executor,
        @Nullable StreamTracking tracking,
        Settings settings,
        BooleanSupplier isCancelled,
        Map<String, Object> csvConfig,
        int maxRecordBytes,
        boolean async,
        int rowLimit
    ) {
        return discoverCsvSplits(
            payloads,
            targetStrideBytes,
            executor,
            tracking,
            settings,
            isCancelled,
            csvConfig,
            maxRecordBytes,
            async,
            rowLimit,
            0
        );
    }

    private static SplitDiscoveryResult discoverCsvSplits(
        Map<String, byte[]> payloads,
        long targetStrideBytes,
        @Nullable Executor executor,
        @Nullable StreamTracking tracking,
        Settings settings,
        BooleanSupplier isCancelled,
        Map<String, Object> csvConfig,
        int maxRecordBytes,
        boolean async,
        int rowLimit,
        int taskConcurrency
    ) {
        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy(
            "csv",
            (s, bf) -> new CsvFormatReader(bf, CsvFormatOptions.DEFAULT, "csv", List.of(".csv")),
            Settings.EMPTY,
            null
        );
        formatRegistry.registerExtension(".csv", "csv");
        formatRegistry.byName("csv");

        FileSplitProvider provider = new FileSplitProvider(
            targetStrideBytes,
            new DecompressionCodecRegistry(),
            createMultiFileStorageRegistry(payloads, tracking),
            formatRegistry,
            settings,
            executor
        );

        List<StorageEntry> entries = new ArrayList<>();
        Iterable<String> names = payloads instanceof LinkedHashMap ? payloads.keySet() : new TreeSet<>(payloads.keySet());
        for (String objectName : names) {
            entries.add(new StorageEntry(StoragePath.of("s3://b/" + objectName), payloads.get(objectName).length, Instant.EPOCH));
        }
        FileList fileList = GlobExpander.fileListOf(entries, "s3://b/*.csv");
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            Map.of(),
            csvConfig,
            PartitionMetadata.EMPTY,
            List.of(),
            ExternalSchema.EMPTY,
            null,
            maxRecordBytes,
            isCancelled,
            DeclaredReadSpec.NONE
        );
        if (rowLimit != FormatReader.NO_LIMIT || taskConcurrency > 0) {
            ctx = new SplitDiscoveryContext(
                ctx.metadata(),
                ctx.fileList(),
                ctx.schemaMap(),
                ctx.config(),
                ctx.partitionInfo(),
                ctx.filterHints(),
                ctx.querySchema(),
                ctx.unifiedSchema(),
                ctx.maxRecordBytes(),
                ctx.isCancelled(),
                ctx.declaredReadSpec(),
                ctx.metadataColumnNames(),
                ctx.retainedPartitionKeys(),
                rowLimit,
                ctx.listingMemory(),
                taskConcurrency
            );
        }
        if (async) {
            PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
            Executor fanOut = executor != null ? executor : EsExecutors.DIRECT_EXECUTOR_SERVICE;
            provider.discoverSplitsAsync(ctx, fanOut, future);
            return future.actionGet(30, TimeUnit.SECONDS);
        }
        return provider.discoverSplits(ctx);
    }

    /**
     * Runs split discovery over a glob spanning two formats, so one query holds files cut both ways: quoted CSV is
     * walked, NDJSON is probed at fixed offsets. The format of each file is resolved from its extension, which is
     * what lets a single dataset mix them.
     */
    private static List<ExternalSplit> discoverMixedFormatSplits(Map<String, byte[]> payloads, long targetStrideBytes) {
        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy(
            "csv",
            (s, bf) -> new CsvFormatReader(bf, CsvFormatOptions.DEFAULT, "csv", List.of(".csv")),
            Settings.EMPTY,
            null
        );
        formatRegistry.registerExtension(".csv", "csv");
        formatRegistry.registerLazy("ndjson", (s, bf) -> new NdJsonFormatReader(s, bf, null), Settings.EMPTY, null);
        formatRegistry.registerExtension(".ndjson", "ndjson");

        FileSplitProvider provider = new FileSplitProvider(
            targetStrideBytes,
            new DecompressionCodecRegistry(),
            createMultiFileStorageRegistry(payloads, null),
            formatRegistry,
            Settings.EMPTY,
            null
        );

        List<StorageEntry> entries = new ArrayList<>();
        for (String objectName : new TreeSet<>(payloads.keySet())) {
            entries.add(new StorageEntry(StoragePath.of("s3://b/" + objectName), payloads.get(objectName).length, Instant.EPOCH));
        }
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            GlobExpander.fileListOf(entries, "s3://b/*"),
            Map.of(),
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            ExternalSchema.EMPTY,
            null,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE
        );
        return provider.discoverSplits(ctx).splits();
    }

    /**
     * Counts storage streams opened and how many were open at once. Each opened stream waits for
     * {@code expectedOverlap} peers to arrive, bounded by a timeout so a serialized run still finishes and simply
     * reports a peak of 1. Without that wait, in-memory reads finish so fast that an assertion about overlapping
     * probes would depend on scheduling luck.
     */
    private static final class StreamTracking {
        private static final long OVERLAP_WAIT_MILLIS = 5_000;
        private static final int NEVER_FAIL = 0;

        final AtomicInteger peakInFlight = new AtomicInteger();
        final AtomicInteger opens = new AtomicInteger();
        final AtomicInteger closes = new AtomicInteger();
        /** Storage objects handed out, which planning does before any stream is opened. */
        final AtomicInteger objects = new AtomicInteger();
        private final AtomicInteger inFlight = new AtomicInteger();
        private final CountDownLatch overlap;
        /** Ordinal of the stream whose reads fail, standing in for a mid-probe I/O error, or {@link #NEVER_FAIL}. */
        private final int failReadsOnOpen;

        StreamTracking(int expectedOverlap) {
            this(expectedOverlap, NEVER_FAIL);
        }

        StreamTracking(int expectedOverlap, int failReadsOnOpen) {
            this.overlap = new CountDownLatch(expectedOverlap);
            this.failReadsOnOpen = failReadsOnOpen;
        }

        /** @return the ordinal of the stream just opened, counting from one */
        int opened() throws InterruptedException {
            int ordinal = opens.incrementAndGet();
            int current = inFlight.incrementAndGet();
            peakInFlight.accumulateAndGet(current, Math::max);
            overlap.countDown();
            overlap.await(OVERLAP_WAIT_MILLIS, TimeUnit.MILLISECONDS);
            return ordinal;
        }

        void closed() {
            closes.incrementAndGet();
            inFlight.decrementAndGet();
        }
    }

    /** Storage provider serving a distinct payload per object name, so a multi-file test can vary file sizes. */
    private static StorageProviderRegistry createMultiFileStorageRegistry(Map<String, byte[]> payloads, @Nullable StreamTracking tracking) {
        return createMultiFileStorageRegistry(payloads, tracking, null);
    }

    /**
     * @param listing what {@code listObjects} serves, for a test whose provider has to discover its own files.
     *                {@code null} keeps it unsupported, which is what every test that hands over a complete file
     *                list wants: listing again would mean the file set came from somewhere it should not have.
     */
    private static StorageProviderRegistry createMultiFileStorageRegistry(
        Map<String, byte[]> payloads,
        @Nullable StreamTracking tracking,
        @Nullable List<StorageEntry> listing
    ) {
        return createMultiFileStorageRegistry(payloads, tracking, listing, new AtomicInteger());
    }

    /** @param listings counts {@code listObjects} calls, for a test about how often the dataset is listed. */
    private static StorageProviderRegistry createMultiFileStorageRegistry(
        Map<String, byte[]> payloads,
        @Nullable StreamTracking tracking,
        @Nullable List<StorageEntry> listing,
        AtomicInteger listings
    ) {
        StorageProviderRegistry registry = new StorageProviderRegistry(Settings.EMPTY);
        StorageProvider provider = new StorageProvider() {
            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) {
                return null; // directory-aware listing is irrelevant to this test double
            }

            @Override
            public StorageObject newObject(StoragePath path) {
                return newObject(path, payloadFor(path).length);
            }

            @Override
            public StorageObject newObject(StoragePath path, long length) {
                return newObject(path, length, Instant.EPOCH);
            }

            @Override
            public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
                byte[] payload = payloadFor(path);
                if (tracking != null) {
                    tracking.objects.incrementAndGet();
                }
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
                        return trackedStream(new ByteArrayInputStream(payload));
                    }

                    @Override
                    public InputStream newStream(long position, long len) {
                        return trackedStream(new ByteArrayInputStream(payload, Math.toIntExact(position), Math.toIntExact(len)));
                    }

                    @Override
                    public long length() {
                        return payload.length;
                    }

                    @Override
                    public Instant lastModified() {
                        return lastModified;
                    }

                    @Override
                    public boolean exists() {
                        return true;
                    }

                    @Override
                    public StoragePath path() {
                        return path;
                    }
                };
            }

            private InputStream trackedStream(InputStream delegate) {
                if (tracking == null) {
                    return delegate;
                }
                int ordinal;
                try {
                    ordinal = tracking.opened();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError("interrupted while tracking stream", e);
                }
                if (ordinal == tracking.failReadsOnOpen) {
                    return new InputStream() {
                        @Override
                        public int read() throws IOException {
                            throw new IOException("connection reset");
                        }
                    };
                }
                return new FilterInputStream(delegate) {
                    @Override
                    public void close() throws IOException {
                        tracking.closed();
                        super.close();
                    }
                };
            }

            private byte[] payloadFor(StoragePath path) {
                byte[] payload = payloads.get(path.objectName());
                assertNotNull("no payload registered for " + path, payload);
                return payload;
            }

            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
                if (listing == null) {
                    throw new UnsupportedOperationException();
                }
                listings.incrementAndGet();
                return new StorageIterator() {
                    private final Iterator<StorageEntry> entries = listing.iterator();

                    @Override
                    public boolean hasNext() {
                        return entries.hasNext();
                    }

                    @Override
                    public StorageEntry next() {
                        return entries.next();
                    }

                    @Override
                    public void close() {}
                };
            }

            @Override
            public boolean exists(StoragePath path) {
                return payloads.containsKey(path.objectName());
            }

            @Override
            public List<String> supportedSchemes() {
                return List.of("s3");
            }

            @Override
            public void close() {}
        };
        registry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> provider));
        return registry;
    }

    /**
     * Full {@link FileSplitProvider#discoverSplits} path for a quoted CSV file whose quoted fields carry
     * embedded newlines and {@code ""}-escaped quotes: it emits multiple record-aligned macro-splits (proving
     * the {@code requiresSequentialWholeFileRead} gate lets a proven-capable quoted splitter through). Every
     * emitted macro-split must begin at a proven record start (balanced quotes before it).
     */
    public void testDiscoverSplitsMacroSplitsQuotedCsv() {
        String quotedLine = "1,\"embedded\nnewline\",\"has \"\"quote\"\"\"\n";

        List<ExternalSplit> splits = discoverRealDelimitedSplits(Map.of(), "q.csv", ".csv", CsvFormatOptions.DEFAULT, quotedLine);
        assertThat("quoted CSV must macro-split", splits.size(), greaterThan(1));
        for (ExternalSplit split : splits) {
            FileSplit fileSplit = (FileSplit) split;
            if (fileSplit.offset() == 0) {
                continue;
            }
            assertEquals(
                "macro-split must be record-aligned",
                "true",
                fileSplit.config().get(FileSplitProvider.RECORD_ALIGNED_MACRO_SPLIT_KEY)
            );
        }
    }

    /**
     * Quoted CSV (the default {@code .csv} mode, whose quoted fields may embed newlines) macro-splits via the
     * proven-probe path: {@link RecordBoundaryProbe#provenBoundaries} emits boundaries for
     * a non-strided but proven-capable splitter. Every emitted boundary must be a true record start, checked
     * against the trusted sequential scanner {@link RecordSplitter#findNextRecordBoundary} looped from the file
     * start (its prefix sums are the true record starts), and the boundaries must be strictly increasing. The
     * payload carries {@code ""}-escaped quotes, embedded newlines, and CRLF rows inside quoted fields so a
     * naive strided scan would mis-split; the probe must not. Demand-truncated walks are
     * {@link #testALimitedQuotedCsvWalkStopsAfterTheCuts}; this case is the full scan #2131 still needs.
     */
    public void testRecordAlignedMacroSplitDiscoveryProvesQuotedCsvBoundaries() throws IOException {
        var blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();

        // Build a CSV payload exceeding 3 MiB so macro-splits form (minimumSegmentSize defaults to 1 MiB).
        // Quoted fields carry both ""-escaped quotes and embedded raw newlines.
        StringBuilder csv = new StringBuilder();
        csv.append("id,name,note\n");
        int dataRows = 0;
        while (csv.length() < 3 * 1024 * 1024) {
            if (dataRows % 3 == 0) {
                csv.append(dataRows).append(",\"has \"\"escaped\"\" quotes\",ok\r\n"); // CRLF row guards \r handling
            } else if (dataRows % 3 == 1) {
                csv.append(dataRows).append(",\"embedded\nnewline\",\"another \"\"quoted\"\" value\"\n");
            } else {
                csv.append(dataRows).append(",simple,value\n");
            }
            dataRows++;
        }
        byte[] payload = csv.toString().getBytes(StandardCharsets.UTF_8);
        long fileLength = payload.length;
        assertTrue("payload must exceed 2 MiB so macro-splits form", fileLength > 2 * 1024 * 1024);

        // multiline_fields => quoting on => CsvRecordSplitter: non-strided but proven-capable.
        var csvReader = (CsvFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of("multiline_fields", true));
        StorageObject obj = createInMemoryStorageObject(payload, StoragePath.of("mem://test.csv"));
        Set<Long> trueStarts = trueRecordStarts(csvReader.recordSplitter(SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES), payload);

        long stride = fileLength / 4;
        RecordBoundaryProbe.ProvenWalk walk = RecordBoundaryProbe.provenBoundaries(
            csvReader.recordSplitter(SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES),
            obj,
            fileLength,
            stride,
            csvReader.minimumSegmentSize(),
            () -> false
        );

        List<Long> starts = walk.boundaries();
        assertFalse("every record here is one the walk can get past", walk.stoppedBeforeEndOfFile());
        assertThat("expected multiple proven macro-split boundaries", starts.size(), greaterThan(1));
        assertEquals("first boundary is always the file start", 0L, (long) starts.get(0));
        long prev = -1;
        for (long start : starts) {
            assertThat("boundaries must be strictly increasing", start, greaterThan(prev));
            prev = start;
            assertTrue("boundary " + start + " must be a true record start", trueStarts.contains(start));
        }
    }

    /**
     * A demand-truncated proven walk stops after {@code maxBoundaries} starts and does not report
     * {@link RecordBoundaryProbe.ProvenWalk#stoppedBeforeEndOfFile()} — that flag is the shortfall
     * warning, not a LIMIT cut. Full-scan #2131 is {@link #testRecordAlignedMacroSplitDiscoveryProvesQuotedCsvBoundaries}.
     */
    public void testProvenBoundariesStopsAtMaxBoundariesWithoutMarkingAShortfall() throws IOException {
        var blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
        byte[] payload = repeatingLines("1,\"embedded\nnewline\",ok\n", 5L * CSV_MIN_SEGMENT_BYTES);
        var csvReader = (CsvFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of("multiline_fields", true));
        StorageObject obj = createInMemoryStorageObject(payload, StoragePath.of("mem://capped.csv"));
        int maxBoundaries = 4;
        RecordBoundaryProbe.ProvenWalk walk = RecordBoundaryProbe.provenBoundaries(
            csvReader.recordSplitter(SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES),
            obj,
            payload.length,
            CSV_MIN_SEGMENT_BYTES,
            csvReader.minimumSegmentSize(),
            () -> false,
            maxBoundaries
        );
        assertEquals(maxBoundaries, walk.boundaries().size());
        assertFalse("a LIMIT cap is not a record the walk could not cut", walk.stoppedBeforeEndOfFile());
        assertThat(walk.getsIssued(), greaterThan(0));
        assertEquals(0L, (long) walk.boundaries().get(0));
    }

    /**
     * The sibling of the quoted case above, for the file shape that cannot converge: quoting on, because that is
     * what {@code .csv} defaults to, and not one quote character in the payload. Nothing can retire the probe's
     * in-quote reading, so every probe returns AMBIGUOUS and every macro-split boundary comes from the exact walk
     * instead - the path the quoted payload above barely touches.
     *
     * <p>It also reads the record starts back out of each span and requires their union to be exactly the
     * whole-file set, which is the property a query over a macro-split file depends on.
     */
    public void testRecordAlignedMacroSplitDiscoveryWalksQuoteFreeCsv() throws IOException {
        var blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();

        StringBuilder csv = new StringBuilder("id,pickup_datetime,passengers,distance,fare\n");
        int dataRows = 0;
        while (csv.length() < 3 * 1024 * 1024) {
            csv.append(dataRows).append(",2024-06-14 02:31:07,").append(dataRows % 6 + 1).append(',');
            csv.append(dataRows % 97).append('.').append(dataRows % 100).append(',').append(dataRows % 53).append(".25");
            // Uneven widths, and a CRLF every seventh row, so records land on every offset modulo the block the
            // walk reads in rather than tiling it.
            csv.append(dataRows % 7 == 0 ? "\r\n" : "\n");
            dataRows++;
        }
        byte[] payload = csv.toString().getBytes(StandardCharsets.UTF_8);
        assertEquals("the payload must contain no quote character", -1, csv.indexOf("\""));
        long fileLength = payload.length;

        var csvReader = (CsvFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of("multiline_fields", true));
        int maxRecordBytes = SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES;
        StorageObject obj = createInMemoryStorageObject(payload, StoragePath.of("mem://quote-free.csv"));
        Set<Long> trueStarts = trueRecordStarts(csvReader.recordSplitter(maxRecordBytes), payload);

        // Every probe must fail to converge, or the boundaries come from the probe instead of the walk.
        long stride = fileLength / 4;
        for (long pos = stride; pos < fileLength; pos += stride) {
            try (InputStream probe = obj.newStream(pos, fileLength - pos)) {
                assertEquals(
                    "a quote-free window cannot prove a boundary, at " + pos,
                    RecordSplitter.AMBIGUOUS,
                    csvReader.recordSplitter(maxRecordBytes).findProvenRecordBoundary(probe)
                );
            }
        }

        RecordBoundaryProbe.ProvenWalk walk = RecordBoundaryProbe.provenBoundaries(
            csvReader.recordSplitter(maxRecordBytes),
            obj,
            fileLength,
            stride,
            csvReader.minimumSegmentSize(),
            () -> false
        );

        List<Long> starts = walk.boundaries();
        assertFalse("every record here is one the walk can get past", walk.stoppedBeforeEndOfFile());
        assertThat("expected multiple macro-split boundaries from the walk", starts.size(), greaterThan(1));
        assertEquals("first boundary is always the file start", 0L, (long) starts.get(0));
        long prev = -1;
        for (long start : starts) {
            assertThat("boundaries must be strictly increasing", start, greaterThan(prev));
            prev = start;
            assertTrue("boundary " + start + " must be a true record start", trueStarts.contains(start));
        }

        // trueRecordStarts carries the post-final-terminator offset as well; the spans never start a record there.
        TreeSet<Long> expected = new TreeSet<>(trueStarts);
        expected.remove(expected.last());
        Set<Long> reconstructed = new TreeSet<>();
        RecordSplitter splitter = csvReader.recordSplitter(maxRecordBytes);
        for (int i = 0; i < starts.size(); i++) {
            long from = starts.get(i);
            long to = i + 1 < starts.size() ? starts.get(i + 1) : fileLength;
            long cursor = from;
            while (cursor < to) {
                reconstructed.add(cursor);
                long consumed = splitter.findNextRecordBoundary(
                    new ByteArrayInputStream(payload, Math.toIntExact(cursor), Math.toIntExact(to - cursor))
                );
                if (consumed < 0) {
                    break;
                }
                cursor += consumed;
            }
        }
        assertEquals("the spans must hold every record exactly once", expected, reconstructed);
    }

    /**
     * True record starts: the file start (0) plus every prefix sum of {@link RecordSplitter#findNextRecordBoundary}
     * consumed lengths from the trusted sequential scanner.
     */
    private static Set<Long> trueRecordStarts(RecordSplitter splitter, byte[] payload) throws IOException {
        Set<Long> starts = new TreeSet<>();
        starts.add(0L);
        long acc = 0;
        BufferedInputStream in = new BufferedInputStream(new ByteArrayInputStream(payload));
        long consumed;
        while ((consumed = splitter.findNextRecordBoundary(in)) >= 0) {
            acc += consumed;
            starts.add(acc);
        }
        return starts;
    }

    /**
     * A payload of {@code rows} strides' worth of fixed-width CSV rows, for the drain-versus-abort tests below.
     * Rows divide the stride exactly so probe offsets land on row boundaries and the byte accounting is exact.
     */
    private static byte[] stridesOfRows(long stride, int strides) {
        String row = "0123456789,0123456789,012345678\n";
        assertEquals("rows must tile the stride exactly", 0, stride % row.length());
        return row.repeat(Math.toIntExact(strides * stride / row.length())).getBytes(StandardCharsets.UTF_8);
    }

    /**
     * A probe with little enough of its window left to transfer drains the rest of it and closes, so the HTTP
     * connection returns to the pool for the next probe to reuse. It must not abort (an aborted partial body drops
     * the connection, forcing a fresh handshake per probe), and it must not open a range to end-of-file (which
     * would drain far more than the window).
     */
    public void testSerialStridedProbesDrainBoundedProbeWindows() throws IOException {
        var blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();

        // A stride at the S3 close-drain threshold caps every window there too, so leftover after
        // the first row is still drained by close() (not abort-on-close) and all probes pool.
        long stride = DecompressingStorageObject.MAX_TRAILING_DRAIN_BYTES;
        byte[] payload = stridesOfRows(stride, 32);
        long fileLength = payload.length;

        DrainSimulatingStorageObject.Tracking tracking = new DrainSimulatingStorageObject.Tracking();
        StorageObject object = DrainSimulatingStorageObject.create(payload, tracking);

        // Plain mode keeps strided probing; macro-split discovery refuses non-strided (default/quoted) CSV,
        // which is read whole-file instead.
        var csvReader = (SegmentableFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of("mode", "plain"));
        List<Long> starts = serialStridedStarts(
            csvReader,
            object,
            fileLength,
            stride,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            NON_BINDING_PROBE_WINDOW
        );

        assertThat("expected multiple macro-split boundaries", starts.size(), greaterThan(1));
        assertEquals("strided probes pool the connection by draining, never abort", 0, tracking.abortCalls.get());
        assertTrue("probe streams must be closed", tracking.closed.get());
        // Each probe transfers exactly its own window, which is the stride here: all of it, because it drained
        // (an abort would have transferred only the few bytes up to the first newline), and no more than it,
        // because the range is bounded rather than opened to end-of-file.
        int probes = RecordBoundaryProbe.stridedPositions(fileLength, stride, csvReader.minimumSegmentSize()).size();
        assertEquals(
            "each probe must drain its own bounded window and no more, of a " + fileLength + " byte file",
            probes * stride,
            tracking.bytesConsumed.get()
        );
    }

    /**
     * A probe that finds its boundary in the first row of a full-width window has nearly all of that window left,
     * and above {@link RecordBoundaryProbe#MAX_DRAIN_BYTES} left the next probe's handshake is the cheaper of the
     * two. Such a probe therefore aborts: it pays a connection per probe and transfers only the bytes it scanned.
     */
    public void testStridedProbesAbortRatherThanDrainWhenTooMuchOfTheWindowIsLeft() throws IOException {
        var blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();

        // The window is the stride, so a stride at twice the drain threshold leaves every probe above it.
        long stride = FULL_WIDTH_WINDOW_BYTES;
        byte[] payload = stridesOfRows(stride, 8);
        long fileLength = payload.length;

        DrainSimulatingStorageObject.Tracking tracking = new DrainSimulatingStorageObject.Tracking();
        StorageObject object = DrainSimulatingStorageObject.create(payload, tracking);

        var csvReader = (SegmentableFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of("mode", "plain"));
        List<Long> starts = serialStridedStarts(
            csvReader,
            object,
            fileLength,
            stride,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            NON_BINDING_PROBE_WINDOW
        );

        int probes = RecordBoundaryProbe.stridedPositions(fileLength, stride, csvReader.minimumSegmentSize()).size();
        assertThat("the fixture must still split the file", starts.size(), greaterThan(1));
        assertEquals("every probe with more than the drain threshold left aborts", probes, tracking.abortCalls.get());
        // Each row falls on a stride boundary, so a probe finds its terminator within the first row and reads
        // essentially nothing. Draining would instead have transferred all of the file.
        assertThat(
            "an aborting probe transfers only what it scanned; consumed " + tracking.bytesConsumed.get() + " of " + fileLength,
            tracking.bytesConsumed.get(),
            lessThan(fileLength / 8)
        );
    }

    /**
     * The release rule turns on how much of the window is left to transfer, and on nothing else. Two probes open
     * the same full-width window at the same offset of the same file, and differ only in how far the record there
     * runs: the one that scans down to {@link RecordBoundaryProbe#MAX_DRAIN_BYTES} left drains, the one that finds
     * its boundary immediately aborts.
     */
    public void testTheReleaseRuleTurnsOnTheBytesLeftToTransfer() throws IOException {
        long window = FULL_WIDTH_WINDOW_BYTES;

        DrainSimulatingStorageObject.Tracking drainedIt = probeWindowWhoseRecordRunsFor(window - RecordBoundaryProbe.MAX_DRAIN_BYTES);
        assertEquals("a probe with only the threshold left drains its window", 0, drainedIt.abortCalls.get());
        assertEquals("which transfers all of it", window, drainedIt.bytesConsumed.get());

        DrainSimulatingStorageObject.Tracking abortedIt = probeWindowWhoseRecordRunsFor(64);
        assertEquals("a probe with more than the threshold left aborts instead", 1, abortedIt.abortCalls.get());
        assertThat("transferring only what it scanned", abortedIt.bytesConsumed.get(), lessThan(window));
    }

    /**
     * Probes one full-width window whose record at the probe offset ends {@code recordBytes} in, and reports what
     * the storage object saw. The offset, the stride and so the window are the same for every call, so the bytes
     * the probe is left to transfer are the only thing that varies.
     */
    private static DrainSimulatingStorageObject.Tracking probeWindowWhoseRecordRunsFor(long recordBytes) throws IOException {
        int window = Math.toIntExact(FULL_WIDTH_WINDOW_BYTES);
        byte[] payload = new byte[3 * window];
        Arrays.fill(payload, (byte) 'x');
        // A newline just before the probe offset, so the offset itself starts a record, and the one that ends it.
        payload[window - 1] = '\n';
        payload[Math.toIntExact(window + recordBytes) - 1] = '\n';
        payload[payload.length - 1] = '\n';

        DrainSimulatingStorageObject.Tracking tracking = new DrainSimulatingStorageObject.Tracking();
        StorageObject object = DrainSimulatingStorageObject.create(payload, tracking);
        RecordBoundaryProbe.probeAt(
            stridedSplitter(),
            object,
            window,
            payload.length,
            1,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            RecordBoundaryProbe.gridWindow(window, NON_BINDING_PROBE_WINDOW),
            () -> false
        );
        return tracking;
    }

    // strided macro-split discovery: fixed probe offsets, independent probes

    /**
     * A strided (newline-terminated) record splitter. Plain-mode CSV turns quoting off, so every newline
     * terminates a record and the splitter can be probed at any offset, exactly like NDJSON's.
     */
    private static RecordSplitter stridedSplitter() {
        var blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
        var reader = (SegmentableFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of("mode", "plain"));
        return reader.recordSplitter(SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES);
    }

    /**
     * A strided walk probes fixed multiples of the stride rather than re-anchoring on each boundary it finds.
     * That independence is what lets the probes run concurrently: every position is known before any read.
     */
    public void testMacroSplitProbePositionsAreFixedStrideMultiples() {
        assertEquals(List.of(100L, 200L, 300L, 400L), RecordBoundaryProbe.stridedPositions(500, 100, 1));
    }

    /** A stride offset with less than a minimum segment behind it would produce a runt split, so it is not probed. */
    public void testMacroSplitProbePositionsStopBeforeAShortTail() {
        assertEquals(List.of(100L, 200L), RecordBoundaryProbe.stridedPositions(500, 100, 250));
        assertEquals(List.of(), RecordBoundaryProbe.stridedPositions(500, 100, 500));
    }

    /** No offset is inside a file at or below one stride, which is the caller's "too small to split" case. */
    public void testMacroSplitProbePositionsEmptyForFileWithinOneStride() {
        assertEquals(List.of(), RecordBoundaryProbe.stridedPositions(100, 100, 1));
        assertEquals(List.of(), RecordBoundaryProbe.stridedPositions(60, 100, 1));
    }

    /** The file start is always a split start, and each probed boundary follows in probe order. */
    public void testReduceProbeOutcomesSeedsTheFileStart() {
        List<Long> boundaries = RecordBoundaryProbe.reduce(
            List.of(RecordBoundaryProbe.Outcome.at(120), RecordBoundaryProbe.Outcome.at(240))
        );
        assertEquals(List.of(0L, 120L, 240L), boundaries);
    }

    /**
     * An offset that yielded no boundary costs the one split it would have started: the boundaries after it still
     * stand, and the splits either side of it merge into the one that spans it.
     */
    public void testReduceProbeOutcomesSkipsAnOffsetThatFoundNoBoundary() {
        List<Long> boundaries = RecordBoundaryProbe.reduce(
            List.of(RecordBoundaryProbe.Outcome.at(120), RecordBoundaryProbe.Outcome.NONE, RecordBoundaryProbe.Outcome.at(360))
        );
        assertEquals(List.of(0L, 120L, 360L), boundaries);
    }

    /**
     * A found boundary that would leave a short tail is dropped the same way as an offset that found nothing:
     * it does not start a split, and the spans either side of it merge.
     */
    public void testReduceProbeOutcomesSkipsATailTooShortOffset() {
        List<Long> boundaries = RecordBoundaryProbe.reduce(
            List.of(RecordBoundaryProbe.Outcome.at(120), RecordBoundaryProbe.Outcome.TAIL_TOO_SHORT, RecordBoundaryProbe.Outcome.at(360))
        );
        assertEquals(List.of(0L, 120L, 360L), boundaries);
    }

    /** Two stride offsets landing inside one record resolve to the same boundary; only one split starts there. */
    public void testReduceProbeOutcomesDropsBoundariesThatDoNotAdvance() {
        List<Long> boundaries = RecordBoundaryProbe.reduce(
            List.of(RecordBoundaryProbe.Outcome.at(120), RecordBoundaryProbe.Outcome.at(120), RecordBoundaryProbe.Outcome.at(240))
        );
        assertEquals(List.of(0L, 120L, 240L), boundaries);
    }

    /**
     * A record longer than the probe window leaves no boundary to split at, so the probe yields none rather than
     * reading on to end-of-file. Bounding the read is what keeps a probe a small, predictable ranged GET.
     */
    public void testProbeStridedBoundaryYieldsNoBoundaryWhenNoneInWindow() throws IOException {
        int window = 64 * 1024;
        byte[] payload = new byte[4 * window];
        Arrays.fill(payload, (byte) 'x');
        payload[payload.length - 1] = '\n';
        StorageObject object = createInMemoryStorageObject(payload, StoragePath.of("mem://long-line.ndjson"));

        RecordBoundaryProbe.Outcome outcome = RecordBoundaryProbe.probeAt(
            stridedSplitter(),
            object,
            window,
            payload.length,
            1,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            RecordBoundaryProbe.gridWindow(window, NON_BINDING_PROBE_WINDOW),
            () -> false
        );

        assertEquals("a record spanning the whole window leaves nothing to split at", RecordBoundaryProbe.Outcome.NONE, outcome);
    }

    /**
     * Every probe of a walk opens the window it was configured with, whatever the size of the walk. That is what
     * makes a walk's cost in bytes its offset count times that width, so raising either of the two numbers a
     * caller states cannot narrow what the other one buys.
     */
    public void testEveryProbeOpensTheConfiguredWindowWhateverTheOffsetCount() throws IOException {
        long window = 4 * 1024;
        long stride = 16 * 1024;
        for (int offsetCount : new int[] { 1, 2, 16, 250 }) {
            // One record from end to end, so no probe finds a boundary and each reads all of its window rather
            // than stopping at a terminator part way through it.
            byte[] payload = oneRecordSpanning((offsetCount + 1) * stride);
            List<Long> positions = RecordBoundaryProbe.stridedPositions(payload.length, stride, 1);
            assertEquals("the file must offer exactly the offsets under test", offsetCount, positions.size());

            DrainSimulatingStorageObject.Tracking tracking = new DrainSimulatingStorageObject.Tracking();
            RecordBoundaryProbe.stridedOutcomes(
                stridedSplitter(),
                DrainSimulatingStorageObject.create(payload, tracking),
                payload.length,
                positions,
                1,
                stride,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                window,
                () -> false
            );

            assertEquals(
                "a walk over " + offsetCount + " offsets reads one whole configured window per offset",
                offsetCount * window,
                tracking.bytesConsumed.get()
            );
        }
    }

    /**
     * Which of the terms binds the window is whichever the caller made narrowest: the record cap above the
     * configured window leaves the cap in charge, and a configured window below it takes over. A grid walk's
     * stride is folded into the width it asks for rather than being a term of its own, so a caller asking for
     * small splits still gets small probes.
     */
    public void testTheProbeWindowFollowsWhicheverBoundIsTightest() {
        long fileLength = 64L * 1024 * 1024 * 1024;
        int maxRecordBytes = SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES;
        long wideStride = fileLength;

        assertEquals(
            "a window above the record cap leaves the cap what the window is worth",
            maxRecordBytes,
            RecordBoundaryProbe.probeWindow(0, fileLength, maxRecordBytes, 2L * maxRecordBytes)
        );
        assertEquals(
            "a window below it is what the probe gets",
            RecordBoundaryProbe.DEFAULT_SPLIT_PROBE_WINDOW,
            RecordBoundaryProbe.probeWindow(0, fileLength, maxRecordBytes, RecordBoundaryProbe.DEFAULT_SPLIT_PROBE_WINDOW)
        );
        assertEquals(
            "a stride wider than the configured window leaves the window in charge",
            RecordBoundaryProbe.DEFAULT_SPLIT_PROBE_WINDOW,
            RecordBoundaryProbe.gridWindow(wideStride, RecordBoundaryProbe.DEFAULT_SPLIT_PROBE_WINDOW)
        );
        assertEquals(
            "and a stride below both of those is what binds instead",
            4096L,
            RecordBoundaryProbe.probeWindow(
                0,
                fileLength,
                maxRecordBytes,
                RecordBoundaryProbe.gridWindow(4096, RecordBoundaryProbe.DEFAULT_SPLIT_PROBE_WINDOW)
            )
        );
    }

    /** A boundary too close to end-of-file would leave a short final split, so the probe yields tail-too-short instead. */
    public void testProbeStridedBoundaryYieldsTailTooShortWhenTailIsBelowMinimumSegment() throws IOException {
        byte[] payload = "aaaa\nbbbb\ncccc\n".getBytes(StandardCharsets.UTF_8);
        StorageObject object = createInMemoryStorageObject(payload, StoragePath.of("mem://short.ndjson"));
        RecordSplitter splitter = stridedSplitter();

        int maxRecordBytes = SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES;
        assertEquals(
            RecordBoundaryProbe.Outcome.at(10),
            RecordBoundaryProbe.probeAt(
                splitter,
                object,
                5,
                payload.length,
                5,
                maxRecordBytes,
                RecordBoundaryProbe.gridWindow(payload.length, NON_BINDING_PROBE_WINDOW),
                () -> false
            )
        );
        // With a 6-byte minimum segment, the same boundary leaves only 5 of the 15 bytes behind it.
        assertEquals(
            RecordBoundaryProbe.Outcome.TAIL_TOO_SHORT,
            RecordBoundaryProbe.probeAt(
                splitter,
                object,
                5,
                payload.length,
                6,
                maxRecordBytes,
                RecordBoundaryProbe.gridWindow(payload.length, NON_BINDING_PROBE_WINDOW),
                () -> false
            )
        );
    }

    /**
     * A probe that fails mid-read aborts its stream rather than draining it: the read is not going to be reused,
     * so the connection (and the storage permit it holds) should be released at once instead of after pointlessly
     * transferring the rest of the window.
     */
    public void testProbeStridedBoundaryAbortsAFailedRead() {
        AtomicInteger abortCalls = new AtomicInteger();
        StorageObject failing = new StorageObject() {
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
                return newStream(0, 1);
            }

            @Override
            public InputStream newStream(long position, long length) {
                return new InputStream() {
                    @Override
                    public int read() throws IOException {
                        throw new IOException("connection reset");
                    }

                    @Override
                    public void close() {
                        abortCalls.incrementAndGet();
                    }
                };
            }

            @Override
            public long length() {
                return 4096;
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
                return StoragePath.of("mem://failing.ndjson");
            }
        };

        expectThrows(
            IOException.class,
            () -> RecordBoundaryProbe.probeAt(
                stridedSplitter(),
                failing,
                1024,
                4096,
                1,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                RecordBoundaryProbe.gridWindow(1024, NON_BINDING_PROBE_WINDOW),
                () -> false
            )
        );
        assertEquals("a failed probe must abort, not drain", 1, abortCalls.get());
    }

    /**
     * A CRLF straddling the probe window's edge. The CR is the window's last byte, so the scan looking for the LF
     * behind it sees the window end and reports a clean terminator at the CR. Cutting there would start the next
     * split on the orphaned LF, which is not a record start, so the offset yields nothing instead and the span
     * open across it runs on to the next offset that does resolve.
     */
    public void testABoundaryAtTheEdgeOfATruncatedWindowIsRejected() throws IOException {
        int window = 4096;
        // The probe at `window` reads [window, 2 * window). Fill that range with non-terminator bytes up to a CR on
        // its very last byte, whose LF is the first byte the probe cannot see.
        byte[] payload = new byte[4 * window];
        Arrays.fill(payload, (byte) 'x');
        payload[window - 1] = '\n';
        payload[2 * window - 1] = '\r';
        payload[2 * window] = '\n';
        payload[payload.length - 1] = '\n';
        StorageObject object = createInMemoryStorageObject(payload, StoragePath.of("mem://crlf-edge.csv"));

        RecordBoundaryProbe.Outcome outcome = RecordBoundaryProbe.probeAt(
            stridedSplitter(),
            object,
            window,
            payload.length,
            1,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            RecordBoundaryProbe.gridWindow(window, NON_BINDING_PROBE_WINDOW),
            () -> false
        );

        assertEquals(
            "a terminator found against the window's edge is not one the file agrees to",
            RecordBoundaryProbe.Outcome.NONE,
            outcome
        );
        // A byte earlier and the LF is inside the window, which is the same file cut the way it should be.
        byte[] insideTheWindow = payload.clone();
        insideTheWindow[2 * window - 1] = 'x';
        insideTheWindow[2 * window - 3] = '\r';
        insideTheWindow[2 * window - 2] = '\n';
        StorageObject shifted = createInMemoryStorageObject(insideTheWindow, StoragePath.of("mem://crlf-inside.csv"));

        assertEquals(
            "the same terminator one byte further in is complete, and is cut at",
            RecordBoundaryProbe.Outcome.at(2L * window - 1),
            RecordBoundaryProbe.probeAt(
                stridedSplitter(),
                shifted,
                window,
                insideTheWindow.length,
                1,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                RecordBoundaryProbe.gridWindow(window, NON_BINDING_PROBE_WINDOW),
                () -> false
            )
        );
    }

    /**
     * A probe cancelled after its scan aborts its stream rather than draining it. The drain exists only to hand a
     * pooled connection to the next probe, and a cancelled query has no next probe, so the transfer would buy
     * nothing.
     */
    public void testAProbeCancelledMidScanAbortsInsteadOfDraining() {
        // A stride at the drain threshold caps the window there, so an uncancelled probe here would drain.
        long stride = RecordBoundaryProbe.MAX_DRAIN_BYTES;
        byte[] payload = stridesOfRows(stride, 3);
        DrainSimulatingStorageObject.Tracking tracking = new DrainSimulatingStorageObject.Tracking();
        StorageObject object = DrainSimulatingStorageObject.create(payload, tracking);

        // False on the probe's entry check, true on the check it makes after finding its boundary.
        AtomicInteger checks = new AtomicInteger();
        BooleanSupplier cancelAfterTheScan = () -> checks.getAndIncrement() > 0;

        TaskCancelledException thrown = expectThrows(
            TaskCancelledException.class,
            () -> RecordBoundaryProbe.probeAt(
                stridedSplitter(),
                object,
                stride,
                payload.length,
                1,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                RecordBoundaryProbe.gridWindow(stride, NON_BINDING_PROBE_WINDOW),
                cancelAfterTheScan
            )
        );
        assertEquals(RecordBoundaryProbe.CANCELLED_MESSAGE, thrown.getMessage());

        assertEquals("a cancelled probe aborts its stream", 1, tracking.abortCalls.get());
        assertThat("and does not drain its window first", tracking.bytesConsumed.get(), lessThan(RecordBoundaryProbe.MAX_DRAIN_BYTES));
    }

    /** A probe checks for cancellation before opening its stream, so a cancelled query issues no further reads. */
    public void testProbeStridedBoundaryFailsFastOnCancellation() {
        AtomicInteger streamsOpened = new AtomicInteger();
        byte[] payload = "aaaa\nbbbb\ncccc\n".getBytes(StandardCharsets.UTF_8);
        StorageObject counting = new StorageObject() {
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
                streamsOpened.incrementAndGet();
                return new ByteArrayInputStream(payload);
            }

            @Override
            public InputStream newStream(long position, long length) {
                streamsOpened.incrementAndGet();
                return new ByteArrayInputStream(payload, (int) position, (int) length);
            }

            @Override
            public long length() {
                return payload.length;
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
                return StoragePath.of("mem://cancelled.ndjson");
            }
        };

        TaskCancelledException thrown = expectThrows(
            TaskCancelledException.class,
            () -> RecordBoundaryProbe.probeAt(
                stridedSplitter(),
                counting,
                5,
                payload.length,
                1,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                RecordBoundaryProbe.gridWindow(payload.length, NON_BINDING_PROBE_WINDOW),
                () -> true
            )
        );
        assertEquals(RecordBoundaryProbe.CANCELLED_MESSAGE, thrown.getMessage());
        assertEquals("a cancelled probe must not read", 0, streamsOpened.get());
    }

    /**
     * A record longer than the probe window at its offset leaves that offset nothing to cut at, so the split that
     * began before it runs on past the record. The offsets beyond the record are probed as usual, so a record no
     * window can span costs the one split its offset would have started, not the splits after it.
     * <p>
     * The record cap is the binding term on the window here, which is why a record under it by a few bytes still
     * yields nothing: the window ends the scan at the same byte the cap would, so what the probe sees is its
     * window running out rather than the splitter reporting the record too large.
     */
    public void testMacroSplitDiscoverySkipsAnOffsetWhoseRecordOutrunsTheProbeWindow() throws IOException {
        var blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
        int maxRecordBytes = 16;
        long stride = 256 * 1024;
        // A record straddling the first stride offset, longer than the window maxRecordBytes allows the probe
        // there. The filler rows divide into the offset exactly, so it starts where meant.
        long oversizedStart = stride - 64;
        StringBuilder csv = new StringBuilder();
        while (csv.length() < oversizedStart) {
            csv.append("tail\n");
        }
        assertEquals("the filler must end exactly where the oversized record starts", oversizedStart, csv.length());
        csv.append("x".repeat(127)).append('\n');
        long oversizedEnd = csv.length();
        while (csv.length() < 2 * CSV_MIN_SEGMENT_BYTES) {
            csv.append("tail\n");
        }
        byte[] payload = csv.toString().getBytes(StandardCharsets.UTF_8);
        StorageObject object = createInMemoryStorageObject(payload, StoragePath.of("mem://test.csv"));
        // Plain mode: the max-record-size verdict is format-agnostic, but macro-split discovery refuses non-strided
        // (default/quoted) CSV. Plain CSV keeps strided probing.
        var csvReader = (SegmentableFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of("mode", "plain"));

        List<Long> starts = serialStridedStarts(csvReader, object, payload.length, stride, maxRecordBytes, NON_BINDING_PROBE_WINDOW);

        // A maximum the record does fit in leaves every offset able to start a split, which is the count to
        // measure the oversized record's cost against.
        List<Long> unrestricted = serialStridedStarts(
            csvReader,
            object,
            payload.length,
            stride,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            NON_BINDING_PROBE_WINDOW
        );
        assertThat("the payload must offer several offsets to probe", unrestricted.size(), greaterThan(2));
        assertEquals("only the offset inside the oversized record loses its split", unrestricted.size() - 1, starts.size());
        for (long start : starts) {
            assertFalse(
                "no split may start inside a record the splitter cannot span: " + start,
                start > oversizedStart && start < oversizedEnd
            );
        }
    }

    /**
     * A record of hundreds of kilobytes, under the record cap and inside one stride, resolves to a boundary: the
     * window a probe opens is set by the stride, the record cap and the configured probe window, so a record far
     * larger than a splitter's read buffer is still measured. A window fixed at some size below the
     * record's length would instead lose the split at that offset, and every offset of a file whose records are
     * all that long, which is the whole file read as one split.
     */
    public void testARecordOfHundredsOfKilobytesResolvesToABoundary() throws IOException {
        var blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
        long stride = 2 * CSV_MIN_SEGMENT_BYTES;
        int longRecordBytes = 512 * 1024;
        String fillerRow = "tail\n";
        // A record straddling the first stride offset, so the probe there has to scan the rest of it to find the
        // terminator. Its start is a whole number of filler rows, so it begins exactly where meant.
        long longRecordStart = ((stride - 64) / fillerRow.length()) * fillerRow.length();
        StringBuilder csv = new StringBuilder();
        while (csv.length() < longRecordStart) {
            csv.append(fillerRow);
        }
        assertEquals("the filler must end exactly where the long record starts", longRecordStart, csv.length());
        csv.append("x".repeat(longRecordBytes - 1)).append('\n');
        long longRecordEnd = csv.length();
        while (csv.length() < 4 * stride) {
            csv.append(fillerRow);
        }
        byte[] payload = csv.toString().getBytes(StandardCharsets.UTF_8);
        StorageObject object = createInMemoryStorageObject(payload, StoragePath.of("mem://long-records.csv"));
        var csvReader = (SegmentableFormatReader) new CsvFormatReader(blockFactory).withConfig(Map.of("mode", "plain"));

        List<Long> starts = serialStridedStarts(
            csvReader,
            object,
            payload.length,
            stride,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            NON_BINDING_PROBE_WINDOW
        );

        int offsetCount = RecordBoundaryProbe.stridedPositions(payload.length, stride, csvReader.minimumSegmentSize()).size();
        assertThat("the payload must offer several offsets to probe", offsetCount, greaterThan(2));
        assertEquals("every offset must resolve, the long record included", offsetCount + 1, starts.size());
        assertTrue("the offset inside the long record must cut at the record's end: " + starts, starts.contains(longRecordEnd));
        assertThat(
            "the probe must have scanned hundreds of kilobytes past its offset to get there",
            longRecordEnd - stride,
            greaterThan(256 * 1024L)
        );
    }

    /**
     * The serial form of the strided walk a node without a discovery executor falls back to: the fixed stride
     * offsets of {@code reader}'s splitter, probed on the calling thread and reduced the same way the concurrent
     * gather reduces them.
     */
    private static List<Long> serialStridedStarts(
        SegmentableFormatReader reader,
        StorageObject object,
        long fileLength,
        long targetStrideBytes,
        int maxRecordBytes,
        long windowBytes
    ) throws IOException {
        long minSegment = reader.minimumSegmentSize();
        List<Long> positions = RecordBoundaryProbe.stridedPositions(fileLength, targetStrideBytes, minSegment);
        return RecordBoundaryProbe.reduce(
            RecordBoundaryProbe.stridedOutcomes(
                reader.recordSplitter(maxRecordBytes),
                object,
                fileLength,
                positions,
                minSegment,
                targetStrideBytes,
                maxRecordBytes,
                windowBytes,
                () -> false
            )
        );
    }

    private static StorageObject createInMemoryStorageObject(byte[] data, StoragePath path) {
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
                return new ByteArrayInputStream(data, (int) position, (int) length);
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
                return path;
            }
        };
    }

    public void testTargetSplitSizeConfigOverride() {
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/data.ndjson"), 3000, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.ndjson");

        Map<String, Object> config = Map.of(FileSplitProvider.CONFIG_TARGET_SPLIT_SIZE, "1kb");
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, config, PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals(1, splits.size());
        assertEquals(3000, ((FileSplit) splits.get(0)).length());
    }

    public void testTargetSplitSizeConfigOverrideMb() {
        long fileSize = 300 * 1024 * 1024L; // 300 MB
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/data.ndjson"), fileSize, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.ndjson");

        Map<String, Object> config = Map.of(FileSplitProvider.CONFIG_TARGET_SPLIT_SIZE, "32mb");
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, config, PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals(1, splits.size());
        assertEquals(fileSize, ((FileSplit) splits.get(0)).length());
    }

    public void testTargetSplitSizeInvalidValue() {
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/data.ndjson"), 3000, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.ndjson");

        Map<String, Object> config = Map.of(FileSplitProvider.CONFIG_TARGET_SPLIT_SIZE, "not_a_number");
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, config, PartitionMetadata.EMPTY, List.of());
        expectThrows(ElasticsearchParseException.class, () -> provider.discoverSplits(ctx));
    }

    public void testTargetSplitSizeUnitlessIsRejected() {
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/data.ndjson"), 3000, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.ndjson");

        Map<String, Object> config = Map.of(FileSplitProvider.CONFIG_TARGET_SPLIT_SIZE, "1024");
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, config, PartitionMetadata.EMPTY, List.of());
        expectThrows(ElasticsearchParseException.class, () -> provider.discoverSplits(ctx));
    }

    public void testTargetSplitSizeZeroIsRejected() {
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/data.ndjson"), 3000, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.ndjson");

        Map<String, Object> config = Map.of(FileSplitProvider.CONFIG_TARGET_SPLIT_SIZE, "0b");
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, config, PartitionMetadata.EMPTY, List.of());
        // Assert the message, not just the type: IllegalArgumentException is far broader than the
        // QlIllegalArgumentException this replaced, so a bare type check would pass on an unrelated failure.
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> provider.discoverSplits(ctx));
        assertThat(e.getMessage(), containsString("target_split_size"));
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
    }

    public void testFileSizeExactlyEqualsSplitSizeProducesSingleSplit() {
        long targetSize = 1000;
        FileSplitProvider splitter = new FileSplitProvider(targetSize);

        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/exact.ndjson"), targetSize, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.ndjson");

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();

        assertEquals("File exactly equal to split size should produce one split", 1, splits.size());
        FileSplit fs = (FileSplit) splits.get(0);
        assertEquals(0, fs.offset());
        assertEquals(targetSize, fs.length());
    }

    public void testDefaultProviderDoesNotByteRangeSplitLargeParquet() {
        long fileSize = 500 * 1024 * 1024L; // 500 MB — well above the 64MB default
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/huge.parquet"), fileSize, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals("Parquet must not be byte-range split even with positive default split size", 1, splits.size());
        FileSplit fs = (FileSplit) splits.get(0);
        assertEquals(0, fs.offset());
        assertEquals(fileSize, fs.length());
    }

    public void testFileSplitSizeMatchesOriginal() {
        long targetSize = 1000;
        long fileSize = 2500;
        FileSplitProvider splitter = new FileSplitProvider(targetSize);

        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/data.ndjson"), fileSize, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.ndjson");

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();

        long totalBytes = 0;
        for (ExternalSplit split : splits) {
            totalBytes += ((FileSplit) split).length();
        }
        assertEquals(fileSize, totalBytes);
    }

    public void testRangeAwareSplitsForParquet() {
        SplitRange[] fakeRanges = {
            new SplitRange(100, 500, Map.of("_stats.row_count", 100L)),
            new SplitRange(700, 600, Map.of("_stats.row_count", 200L)),
            new SplitRange(1400, 400, Map.of("_stats.row_count", 300L)) };

        RangeAwareFormatReader mockReader = createMockRangeReader(List.of(fakeRanges[0], fakeRanges[1], fakeRanges[2]));

        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy("parquet", (s, bf) -> mockReader, Settings.EMPTY, null);
        formatRegistry.byName("parquet");

        StorageProviderRegistry storageRegistry = createMockStorageRegistry();

        FileSplitProvider splitter = new FileSplitProvider(
            FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
            new DecompressionCodecRegistry(),
            storageRegistry,
            formatRegistry,
            Settings.EMPTY
        );

        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/data.parquet"), 2000, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();

        assertEquals(3, splits.size());
        for (int i = 0; i < splits.size(); i++) {
            FileSplit fs = (FileSplit) splits.get(i);
            assertEquals(fakeRanges[i].offset(), fs.offset());
            assertEquals(fakeRanges[i].length(), fs.length());
            assertEquals("true", fs.config().get(FileSplitProvider.RANGE_SPLIT_KEY));
            assertEquals("2000", fs.config().get(FileSplitProvider.FILE_LENGTH_KEY));
            assertNotNull(fs.statistics());
            assertEquals(fakeRanges[i].statistics().get("_stats.row_count"), fs.statistics().get("_stats.row_count"));
        }
    }

    public void testRangeAwareSplitsReusePrebuiltSplitStats() {
        Map<String, Object> raw = Map.of(
            SourceStatisticsSerializer.STATS_ROW_COUNT,
            100L,
            SourceStatisticsSerializer.columnMinKey("id"),
            1L,
            SourceStatisticsSerializer.columnMaxKey("id"),
            9L,
            SourceStatisticsSerializer.columnValueCountKey("id"),
            100L,
            SourceStatisticsSerializer.columnNullCountKey("id"),
            0L
        );
        SplitStats built = SplitStats.of(raw);
        SplitRange range = new SplitRange(100, 500, raw).withSplitStats(built);
        RangeAwareFormatReader mockReader = createMockRangeReader(List.of(range));
        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy("parquet", (s, bf) -> mockReader, Settings.EMPTY, null);
        formatRegistry.byName("parquet");
        FileSplitProvider splitter = new FileSplitProvider(
            FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
            new DecompressionCodecRegistry(),
            createMockStorageRegistry(),
            formatRegistry,
            Settings.EMPTY
        );
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/data.parquet"), 2000, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");
        List<DatasetField> attributes = List.of(datasetColumn("id", DataType.LONG, false));
        Map<String, DataType> types = Map.of("id", DataType.LONG);
        ExternalSchema schema = new ExternalSchema(attributes);
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            Map.of(entry.path(), new SchemaReconciliation.FileSchemaInfo(schema, null, null, types)),
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            schema,
            schema,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();

        assertEquals(1, splits.size());
        assertSame(built, ((FileSplit) splits.get(0)).splitStats());

        DeclaredReadSpec declared = DeclaredReadSpec.of(Map.of(), Map.of("id", "epoch_second"), Set.of("id"));
        SplitDiscoveryContext declaredCtx = new SplitDiscoveryContext(
            null,
            fileList,
            Map.of(entry.path(), new SchemaReconciliation.FileSchemaInfo(schema, null, null, Map.of("id", DataType.LONG))),
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            schema,
            schema,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            declared
        );
        List<ExternalSplit> declaredSplits = splitter.discoverSplits(declaredCtx).splits();
        assertEquals(1, declaredSplits.size());
        assertNotSame(built, ((FileSplit) declaredSplits.get(0)).splitStats());
    }

    public void testRawSplitStatsNotReusedWhenNormalizationChangesTheMap() {
        Map<String, Object> raw = Map.of(
            SourceStatisticsSerializer.STATS_ROW_COUNT,
            100L,
            SourceStatisticsSerializer.columnMinKey("ts"),
            1L,
            SourceStatisticsSerializer.columnMaxKey("ts"),
            9L,
            SourceStatisticsSerializer.columnValueCountKey("ts"),
            100L,
            SourceStatisticsSerializer.columnNullCountKey("ts"),
            0L
        );
        SplitStats built = SplitStats.of(raw);
        assertSame(
            built,
            discoverStampedRange(
                built,
                raw,
                DataType.DATE_NANOS,
                DataType.DATE_NANOS,
                Map.of("ts", DataType.DATE_NANOS),
                DeclaredReadSpec.NONE,
                null
            ).splitStats()
        );
        assertNotSame(
            built,
            discoverStampedRange(built, raw, DataType.DATETIME, DataType.DATE_NANOS, null, DeclaredReadSpec.NONE, null).splitStats()
        );
        assertNotSame(
            built,
            discoverStampedRange(
                built,
                raw,
                DataType.DATETIME,
                DataType.DATETIME,
                Map.of("ts", DataType.LONG),
                DeclaredReadSpec.of(Map.of(), Map.of("ts", "epoch_second"), Set.of("ts")),
                null
            ).splitStats()
        );
        assertNotSame(
            built,
            discoverStampedRange(
                built,
                raw,
                DataType.LONG,
                DataType.LONG,
                Map.of("ts", DataType.LONG),
                DeclaredReadSpec.NONE,
                Map.of(SourceStatisticsSerializer.columnMinUnservableKey("ts"), Boolean.TRUE)
            ).splitStats()
        );
        assertNotSame(
            built,
            discoverStampedRange(
                built,
                raw,
                DataType.LONG,
                DataType.LONG,
                Map.of("ts", DataType.UNSIGNED_LONG),
                DeclaredReadSpec.NONE,
                null
            ).splitStats()
        );
    }

    private static FileSplit discoverStampedRange(
        SplitStats built,
        Map<String, Object> raw,
        DataType fileType,
        DataType reconciledType,
        @Nullable Map<String, DataType> inferred,
        DeclaredReadSpec spec,
        @Nullable Map<String, Object> folded
    ) {
        FileSplitProvider splitter = splitterFor(createMockRangeReader(List.of(new SplitRange(100, 500, raw).withSplitStats(built))));
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/data.parquet"), 2000, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");
        List<DatasetField> fileAttrs = List.of(datasetColumn("ts", fileType, false));
        List<DatasetField> unifiedAttrs = List.of(datasetColumn("ts", reconciledType, false));
        ExternalSchema unified = new ExternalSchema(unifiedAttrs);
        SourceMetadata metadata = folded == null
            ? null
            : new SimpleSourceMetadata(unifiedAttrs, "parquet", "s3://b/*.parquet", null, null, folded, Map.of());
        List<ExternalSplit> splits = splitter.discoverSplits(
            new SplitDiscoveryContext(
                metadata,
                fileList,
                Map.of(entry.path(), new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(fileAttrs), null, null, inferred)),
                Map.of(),
                PartitionMetadata.EMPTY,
                List.of(),
                unified,
                unified,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                () -> false,
                spec
            )
        ).splits();
        assertEquals(1, splits.size());
        return (FileSplit) splits.get(0);
    }

    public void testRangeAwareSplitsRekeyRenamesAndPoisonRetypesDeclaredStats() {
        // Footer range stats are keyed by PHYSICAL names (id, amount) and hold inferred-type values. A declaration
        // renames id->emp_id (same type: LONG) and re-types amount->price (LONG->KEYWORD). The split boundary must
        // rekey the rename (values unchanged, so emp_id keeps correct min/max/count) and poison the re-type (price's
        // extrema dropped + markers written, counts stripped), while row_count survives so COUNT(*) stays warm.
        Map<String, Object> rawStats = new HashMap<>();
        rawStats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        rawStats.put(SourceStatisticsSerializer.columnMinKey("id"), 0L);
        rawStats.put(SourceStatisticsSerializer.columnMaxKey("id"), 99L);
        rawStats.put(SourceStatisticsSerializer.columnValueCountKey("id"), 100L);
        rawStats.put(SourceStatisticsSerializer.columnMinKey("amount"), 5L);
        rawStats.put(SourceStatisticsSerializer.columnValueCountKey("amount"), 100L);

        RangeAwareFormatReader mockReader = createMockRangeReader(List.of(new SplitRange(100, 500, rawStats)));
        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy("parquet", (s, bf) -> mockReader, Settings.EMPTY, null);
        formatRegistry.byName("parquet");
        FileSplitProvider splitter = new FileSplitProvider(
            FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
            new DecompressionCodecRegistry(),
            createMockStorageRegistry(),
            formatRegistry,
            Settings.EMPTY
        );

        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/data.parquet"), 2000, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");

        // Overlaid (logical) read schema + unified schema: emp_id:long, price:keyword. Pre-overlay inferred file types
        // (physical): id:long, amount:long.
        List<DatasetField> overlaid = List.of(
            datasetColumn("emp_id", DataType.LONG, false),
            datasetColumn("price", DataType.KEYWORD, false)
        );
        Map<String, DataType> inferredTypes = Map.of("id", DataType.LONG, "amount", DataType.LONG);
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = Map.of(
            entry.path(),
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(overlaid), null, null, inferredTypes)
        );
        DeclaredReadSpec spec = DeclaredReadSpec.of(
            Map.of("emp_id", "id", "price", "amount"), // logical -> physical
            Map.of(),
            Set.of("emp_id", "price")
        );
        ExternalSchema schema = new ExternalSchema(overlaid);
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaMap,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            schema,
            schema,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            spec
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();
        assertEquals(1, splits.size());
        Map<String, Object> stats = ((FileSplit) splits.get(0)).statistics();

        // rename: id's family moved to emp_id, physical key gone
        assertEquals(0L, stats.get(SourceStatisticsSerializer.columnMinKey("emp_id")));
        assertEquals(99L, stats.get(SourceStatisticsSerializer.columnMaxKey("emp_id")));
        assertEquals(100L, stats.get(SourceStatisticsSerializer.columnValueCountKey("emp_id")));
        assertNull(stats.get(SourceStatisticsSerializer.columnMinKey("id")));
        // re-type: price poisoned — extremum dropped + marker written, count stripped
        assertNull(stats.get(SourceStatisticsSerializer.columnMinKey("price")));
        assertEquals(Boolean.TRUE, stats.get(SourceStatisticsSerializer.columnMinUnservableKey("price")));
        assertNull(stats.get(SourceStatisticsSerializer.columnValueCountKey("price")));
        // COUNT(*) stays warm
        assertEquals(100L, stats.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
    }

    /**
     * Footer {@code start} in epoch seconds, mapping {@code @timestamp <- start, epoch_second}: split stats
     * land on {@code @timestamp} in millis. An hourly filter drops non-overlapping splits; a full-day filter
     * drops none.
     */
    public void testRangeAwareSplitsRescaleEpochSecondAndDropStatsMisses() {
        long rawMin = 1_763_596_800L; // 2025-11-20T00:00:00Z
        long rawMax = 1_763_597_100L; // +5 minutes
        long hourLaterMin = 1_763_600_400L; // 01:00
        long hourLaterMax = 1_763_600_700L;
        Map<String, Object> inHour = harvestStats("start", rawMin, rawMax);
        Map<String, Object> nextHour = harvestStats("start", hourLaterMin, hourLaterMax);

        RangeAwareFormatReader mockReader = createMockRangeReader(
            List.of(new SplitRange(100, 400, inHour), new SplitRange(500, 400, nextHour))
        );
        FileSplitProvider splitter = splitterFor(mockReader);
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/data.parquet"), 2000, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");

        List<DatasetField> overlaid = List.of(datasetColumn("@timestamp", DataType.DATETIME, false));
        ExternalSchema schema = new ExternalSchema(overlaid);
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = Map.of(
            entry.path(),
            new SchemaReconciliation.FileSchemaInfo(schema, null, null, Map.of("start", DataType.LONG))
        );
        DeclaredReadSpec spec = DeclaredReadSpec.of(
            Map.of("@timestamp", "start"),
            Map.of("@timestamp", "epoch_second"),
            Set.of("@timestamp")
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaMap,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            schema,
            schema,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            spec
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();
        assertEquals(2, splits.size());
        Map<String, Object> first = ((FileSplit) splits.get(0)).statistics();
        assertEquals(rawMin * 1_000L, first.get(SourceStatisticsSerializer.columnMinKey("@timestamp")));
        assertEquals(rawMax * 1_000L, first.get(SourceStatisticsSerializer.columnMaxKey("@timestamp")));
        assertEquals(2L, first.get(SourceStatisticsSerializer.columnValueCountKey("@timestamp")));
        assertNull(first.get(SourceStatisticsSerializer.columnMinKey("start")));
        assertNull(first.get(SourceStatisticsSerializer.columnMinUnservableKey("@timestamp")));

        Expression hourly = timestampRange(rawMin * 1_000L, hourLaterMin * 1_000L);
        List<ExternalSplit> hourKept = FileSplitProvider.dropStatsMisses(splits, List.of(hourly));
        assertEquals(1, hourKept.size());
        assertEquals(
            rawMin * 1_000L,
            ((FileSplit) hourKept.get(0)).statistics().get(SourceStatisticsSerializer.columnMinKey("@timestamp"))
        );

        Expression fullDay = timestampRange(rawMin * 1_000L, (rawMin + 86_400L) * 1_000L);
        assertEquals(2, FileSplitProvider.dropStatsMisses(splits, List.of(fullDay)).size());
    }

    /**
     * Dataset-level poison (one sibling out of range) must not wipe per-split rescaled bounds.
     * Hourly prune still drops the non-overlapping range.
     */
    public void testRangeAwareSplitsFoldPoisonKeepsEpochBounds() {
        long rawMin = 1_763_596_800L;
        long rawMax = 1_763_597_100L;
        long hourLaterMin = 1_763_600_400L;
        long hourLaterMax = 1_763_600_700L;
        RangeAwareFormatReader mockReader = createMockRangeReader(
            List.of(
                new SplitRange(100, 400, harvestStats("start", rawMin, rawMax)),
                new SplitRange(500, 400, harvestStats("start", hourLaterMin, hourLaterMax))
            )
        );
        FileSplitProvider splitter = splitterFor(mockReader);
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/data.parquet"), 2000, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");
        List<DatasetField> overlaid = List.of(datasetColumn("@timestamp", DataType.DATETIME, false));
        ExternalSchema schema = new ExternalSchema(overlaid);
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = Map.of(
            entry.path(),
            new SchemaReconciliation.FileSchemaInfo(schema, null, null, Map.of("start", DataType.LONG))
        );
        DeclaredReadSpec spec = DeclaredReadSpec.of(
            Map.of("@timestamp", "start"),
            Map.of("@timestamp", "epoch_second"),
            Set.of("@timestamp")
        );
        Map<String, Object> folded = new HashMap<>();
        folded.put(SourceStatisticsSerializer.columnMinUnservableKey("@timestamp"), Boolean.TRUE);
        folded.put(SourceStatisticsSerializer.columnMaxUnservableKey("@timestamp"), Boolean.TRUE);
        SourceMetadata metadata = new SimpleSourceMetadata(overlaid, "parquet", "s3://b/*.parquet", null, null, folded, Map.of());
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            metadata,
            fileList,
            schemaMap,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            schema,
            schema,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            spec
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();
        assertEquals(2, splits.size());
        Map<String, Object> first = ((FileSplit) splits.get(0)).statistics();
        assertEquals(rawMin * 1_000L, first.get(SourceStatisticsSerializer.columnMinKey("@timestamp")));
        assertEquals(rawMax * 1_000L, first.get(SourceStatisticsSerializer.columnMaxKey("@timestamp")));
        assertNull(first.get(SourceStatisticsSerializer.columnMinUnservableKey("@timestamp")));

        Expression hourly = timestampRange(rawMin * 1_000L, hourLaterMin * 1_000L);
        assertEquals(1, FileSplitProvider.dropStatsMisses(splits, List.of(hourly)).size());
    }

    /**
     * Pin {@code statsFileTypes} to the declared DATETIME so DATETIME+DATE_NANOS union conversion
     * sees millis and scales ×1e6, not LONG (identity, millis served as nanos).
     */
    public void testRangeAwareSplitsEpochSecondUnionByNameArrivesInNanos() {
        long rawMin = 1_763_596_800L;
        long rawMax = 1_763_597_100L;
        RangeAwareFormatReader mockReader = createMockRangeReader(List.of(new SplitRange(100, 500, harvestStats("start", rawMin, rawMax))));
        FileSplitProvider splitter = splitterFor(mockReader);
        List<DatasetField> overlaid = List.of(datasetColumn("@timestamp", DataType.DATETIME, false));
        ExternalSchema unified = new ExternalSchema(List.of(datasetColumn("@timestamp", DataType.DATE_NANOS, false)));
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/part-a.parquet"), 2000, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = Map.of(
            entry.path(),
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(overlaid), null, null, Map.of("start", DataType.LONG))
        );
        DeclaredReadSpec spec = DeclaredReadSpec.of(
            Map.of("@timestamp", "start"),
            Map.of("@timestamp", "epoch_second"),
            Set.of("@timestamp")
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaMap,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            new ExternalSchema(overlaid),
            unified,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            spec
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();
        assertEquals(1, splits.size());
        Map<String, Object> stats = ((FileSplit) splits.get(0)).statistics();
        assertEquals(rawMin * 1_000_000_000L, stats.get(SourceStatisticsSerializer.columnMinKey("@timestamp")));
        assertEquals(rawMax * 1_000_000_000L, stats.get(SourceStatisticsSerializer.columnMaxKey("@timestamp")));
        assertEquals(2L, ((Number) stats.get(SourceStatisticsSerializer.columnValueCountKey("@timestamp"))).longValue());
    }

    public void testRangeAwareSplitsYyyyMMddOnLongStillPoisons() {
        RangeAwareFormatReader mockReader = createMockRangeReader(
            List.of(new SplitRange(100, 500, harvestStats("start", 20251120L, 20251120L)))
        );
        FileSplitProvider splitter = splitterFor(mockReader);
        List<DatasetField> overlaid = List.of(datasetColumn("@timestamp", DataType.DATETIME, false));
        ExternalSchema schema = new ExternalSchema(overlaid);
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/data.parquet"), 2000, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = Map.of(
            entry.path(),
            new SchemaReconciliation.FileSchemaInfo(schema, null, null, Map.of("start", DataType.LONG))
        );
        DeclaredReadSpec spec = DeclaredReadSpec.of(Map.of("@timestamp", "start"), Map.of("@timestamp", "yyyyMMdd"), Set.of("@timestamp"));
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaMap,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            schema,
            schema,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            spec
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();
        assertEquals(1, splits.size());
        assertUnknownColumnStats(((FileSplit) splits.get(0)).statistics(), "@timestamp", 2L);
    }

    /**
     * Mixed files, same logical column: one in-range (rescaled) + one out-of-range (poisoned). Merge
     * is marker-wins, so the dataset has no served aggregate min/max.
     */
    public void testRangeAwareSplitsMixedEpochFilesMarkerWins() {
        long rawMin = 1_763_596_800L;
        long rawMax = 1_763_597_100L;
        long outOfRange = Long.MAX_VALUE / 1_000L + 1;
        StoragePath goodPath = StoragePath.of("s3://b/good.parquet");
        StoragePath badPath = StoragePath.of("s3://b/bad.parquet");
        RangeAwareFormatReader mockReader = new RangeAwareFormatReader() {
            @Override
            public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
                return Configured.empty(this);
            }

            @Override
            public List<SplitRange> cachedSplitRanges(StorageObject object) {
                return null;
            }

            @Override
            public List<SplitRange> discoverSplitRanges(StorageObject object) {
                boolean good = object.path().equals(goodPath);
                Map<String, Object> raw = good ? harvestStats("start", rawMin, rawMax) : harvestStats("start", outOfRange, outOfRange);
                return List.of(new SplitRange(100, 500, raw));
            }

            @Override
            public CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) {
                throw new UnsupportedOperationException("not called during split discovery");
            }

            @Override
            public SourceMetadata metadata(StorageObject object) {
                return null;
            }

            @Override
            public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
                return null;
            }

            @Override
            public String formatName() {
                return "parquet";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".parquet", ".parq");
            }

            @Override
            public RowPositionStrategy rowPositionStrategy() {
                return PassThroughRowPositionStrategy.INSTANCE;
            }

            @Override
            public void close() {}
        };
        FileSplitProvider splitter = splitterFor(mockReader);
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(goodPath, 2000, Instant.EPOCH), new StorageEntry(badPath, 2000, Instant.EPOCH)),
            "s3://b/*.parquet"
        );
        List<DatasetField> overlaid = List.of(datasetColumn("@timestamp", DataType.DATETIME, false));
        ExternalSchema schema = new ExternalSchema(overlaid);
        SchemaReconciliation.FileSchemaInfo info = new SchemaReconciliation.FileSchemaInfo(
            schema,
            null,
            null,
            Map.of("start", DataType.LONG)
        );
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = Map.of(goodPath, info, badPath, info);
        DeclaredReadSpec spec = DeclaredReadSpec.of(
            Map.of("@timestamp", "start"),
            Map.of("@timestamp", "epoch_second"),
            Set.of("@timestamp")
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaMap,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            schema,
            schema,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            spec
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();
        assertEquals(2, splits.size());
        Map<StoragePath, Map<String, Object>> byPath = new HashMap<>();
        for (ExternalSplit split : splits) {
            FileSplit fileSplit = (FileSplit) split;
            byPath.put(fileSplit.path(), fileSplit.statistics());
        }
        Map<String, Object> good = byPath.get(goodPath);
        assertEquals(rawMin * 1_000L, good.get(SourceStatisticsSerializer.columnMinKey("@timestamp")));
        assertEquals(rawMax * 1_000L, good.get(SourceStatisticsSerializer.columnMaxKey("@timestamp")));
        assertNull(good.get(SourceStatisticsSerializer.columnMinUnservableKey("@timestamp")));
        Map<String, Object> bad = byPath.get(badPath);
        assertNull(bad.get(SourceStatisticsSerializer.columnMinKey("@timestamp")));
        assertEquals(Boolean.TRUE, bad.get(SourceStatisticsSerializer.columnMinUnservableKey("@timestamp")));
        assertEquals(Boolean.TRUE, bad.get(SourceStatisticsSerializer.columnMaxUnservableKey("@timestamp")));
        Map<String, Object> merged = SourceStatisticsSerializer.mergeStatistics(List.of(good, bad));
        assertNull("marker-wins: no served aggregate min", merged.get(SourceStatisticsSerializer.columnMinKey("@timestamp")));
        assertNull(merged.get(SourceStatisticsSerializer.columnMaxKey("@timestamp")));
        assertEquals(Boolean.TRUE, merged.get(SourceStatisticsSerializer.columnMinUnservableKey("@timestamp")));
        assertEquals(Boolean.TRUE, merged.get(SourceStatisticsSerializer.columnMaxUnservableKey("@timestamp")));
    }

    public void testRangeAwareSplitsConvertLongExtremaWhenReadSchemaIsPinnedToDouble() {
        // 9007199254740993 is not an exact double; converting LONG->DOUBLE yields 9007199254740992.0.
        // Using the pinned DOUBLE readSchema as the file type skips that convert and leaves the raw Long.
        long notExactDouble = 9007199254740993L;
        Map<String, Object> rawStats = new HashMap<>();
        rawStats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 1L);
        rawStats.put(SourceStatisticsSerializer.columnMinKey("v"), notExactDouble);
        rawStats.put(SourceStatisticsSerializer.columnMaxKey("v"), notExactDouble);

        RangeAwareFormatReader mockReader = createMockRangeReader(List.of(new SplitRange(100, 500, rawStats)));
        FileSplitProvider splitter = splitterFor(mockReader);
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/data.parquet"), 2000, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");

        List<DatasetField> pinned = List.of(datasetColumn("v", DataType.DOUBLE, false));
        ExternalSchema unified = new ExternalSchema(pinned);
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = Map.of(
            entry.path(),
            new SchemaReconciliation.FileSchemaInfo(unified, null, null, Map.of("v", DataType.LONG))
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaMap,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            unified,
            unified,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();
        assertEquals(1, splits.size());
        Map<String, Object> stats = ((FileSplit) splits.get(0)).statistics();
        assertThat(stats.get(SourceStatisticsSerializer.columnMinKey("v")), instanceOf(Double.class));
        assertEquals(9007199254740992.0, stats.get(SourceStatisticsSerializer.columnMinKey("v")));
        assertEquals(9007199254740992.0, stats.get(SourceStatisticsSerializer.columnMaxKey("v")));
    }

    public void testRangeAwareFallbackForEmptyRanges() {
        RangeAwareFormatReader mockReader = createMockRangeReader(List.<SplitRange>of());

        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy("parquet", (s, bf) -> mockReader, Settings.EMPTY, null);
        formatRegistry.byName("parquet");

        StorageProviderRegistry storageRegistry = createMockStorageRegistry();

        FileSplitProvider splitter = new FileSplitProvider(
            FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
            new DecompressionCodecRegistry(),
            storageRegistry,
            formatRegistry,
            Settings.EMPTY
        );

        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/small.parquet"), 500, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();

        assertEquals("Empty ranges should produce single whole-file split", 1, splits.size());
        FileSplit fs = (FileSplit) splits.get(0);
        assertEquals(0, fs.offset());
        assertEquals(500, fs.length());
        assertNull("Whole-file split should not have RANGE_SPLIT_KEY", fs.config().get(FileSplitProvider.RANGE_SPLIT_KEY));
    }

    /**
     * Files that disagree on what {@code x} is make it unsupported. The split of the file that has it as a number says it is
     * unsupported there too, so a node of any version reads it as null and counts none of its values.
     */
    public void testSplitHasAColumnAsTheQueryHasItWhenUnsupported() {
        DatasetField id = datasetColumn("id", DataType.LONG, false);
        DatasetField unsupported = datasetColumn("x", DataType.UNSUPPORTED, true);
        DatasetField name = datasetColumn("name", DataType.KEYWORD, false);
        ExternalSchema unified = new ExternalSchema(List.of(id, unsupported, name));
        SourceStatistics resolved = statsWithColumns(
            3L,
            1,
            Map.of("id", columnStats(1L, 9L, 3L), "x", columnStats(1L, 9L, 3L), "name", columnStats("a", "b", 3L))
        );

        for (DataType inFile : List.of(DataType.LONG, DataType.UNSUPPORTED)) {
            ExternalSchema file = new ExternalSchema(List.of(id, datasetColumn("x", inFile, true), name));
            for (FileSplit split : List.of(
                splitOf(unified, file, null, new SplitRange(100, 500, harvestStatsOf("id", "x", "name"))),
                splitOf(unified, file, resolved, new SplitRange(100, 500, Map.of()))
            )) {
                assertEquals(unified.attributes(), split.readSchema());
                SplitStats stats = split.splitStats();
                assertEquals(3L, stats.rowCount());
                assertEquals(3L, stats.columnNullCount("x"));
                assertTrue(stats.hasColumn("id"));
                assertTrue(stats.hasColumn("name"));
            }
        }
    }

    /** A column the file lacks, or has no counts for, leaves nothing to remove, so the footer's statistics are shared. */
    public void testSplitSharesStatisticsWithoutCountsOfAnUnsupportedColumn() {
        DatasetField id = datasetColumn("id", DataType.LONG, false);
        DatasetField unsupported = datasetColumn("x", DataType.UNSUPPORTED, true);
        ExternalSchema unified = new ExternalSchema(List.of(id, unsupported));
        Map<String, Object> sizeOnly = harvestStatsOf("id");
        sizeOnly.put(SourceStatisticsSerializer.columnSizeBytesKey("x"), 24L);

        for (Map<String, Object> raw : List.of(harvestStatsOf("id"), sizeOnly)) {
            ExternalSchema file = raw == sizeOnly ? unified : new ExternalSchema(List.of(id));
            SplitStats built = SplitStats.of(raw);
            assertSame(built, splitOf(unified, file, null, new SplitRange(100, 500, raw).withSplitStats(built)).splitStats());
        }
    }

    private static Map<String, Object> harvestStatsOf(String... columns) {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 3L);
        for (String column : columns) {
            stats.put(SourceStatisticsSerializer.columnValueCountKey(column), 3L);
            stats.put(SourceStatisticsSerializer.columnNullCountKey(column), 0L);
            stats.put(SourceStatisticsSerializer.columnSizeBytesKey(column), 24L);
        }
        return stats;
    }

    /** The one split of a file, with {@code resolved} statistics from resolution or those of {@code range} from its footer. */
    private static FileSplit splitOf(ExternalSchema unified, ExternalSchema file, SourceStatistics resolved, SplitRange range) {
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/a.parquet"), 2000, Instant.EPOCH);
        ColumnMapping mapping = SchemaReconciliation.computeMapping(unified.attributes(), file.attributes());
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet"),
            Map.of(entry.path(), new SchemaReconciliation.FileSchemaInfo(file, mapping, resolved)),
            Map.of("schema_resolution", "union_by_name"),
            PartitionMetadata.EMPTY,
            List.of(),
            unified,
            unified,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE
        );
        List<ExternalSplit> splits = splitterFor(createMockRangeReader(List.of(range))).discoverSplits(ctx).splits();
        assertEquals(1, splits.size());
        return (FileSplit) splits.get(0);
    }

    public void testRangeAwareSingleRowGroupReturnsOneRangeWithStats() {
        SplitRange singleRange = new SplitRange(4, 496, Map.of("_stats.row_count", 1000L, "_stats.columns.id.null_count", 0L));
        RangeAwareFormatReader mockReader = createMockRangeReader(List.of(singleRange));

        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy("parquet", (s, bf) -> mockReader, Settings.EMPTY, null);
        formatRegistry.byName("parquet");

        StorageProviderRegistry storageRegistry = createMockStorageRegistry();

        FileSplitProvider splitter = new FileSplitProvider(
            FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
            new DecompressionCodecRegistry(),
            storageRegistry,
            formatRegistry,
            Settings.EMPTY
        );

        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/one_rg.parquet"), 500, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();

        assertEquals("Single range should produce one split", 1, splits.size());
        FileSplit fs = (FileSplit) splits.get(0);
        assertEquals(4, fs.offset());
        assertEquals(496, fs.length());
        assertEquals("true", fs.config().get(FileSplitProvider.RANGE_SPLIT_KEY));
        assertNotNull("Split stats should be populated", fs.statistics());
        assertEquals(1000L, fs.statistics().get("_stats.row_count"));
        assertEquals(0L, fs.statistics().get("_stats.columns.id.null_count"));
    }

    public void testRangeAwareSingleUnitHarvestSkipsDiscovery() {
        AtomicInteger discoverCalls = new AtomicInteger();
        RangeAwareFormatReader mockReader = createMockRangeReader(
            List.of(new SplitRange(100, 400, Map.of("_stats.row_count", 999L))),
            discoverCalls
        );
        FileSplitProvider splitter = splitterFor(mockReader);
        // Size is irrelevant: an 80 MiB single-unit file is still one split.
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/wide.parquet"), 80L * 1024 * 1024, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = Map.of(
            entry.path(),
            new SchemaReconciliation.FileSchemaInfo(
                new ExternalSchema(List.of(refAttr("id"))),
                null,
                statsWithColumns(1234L, 1, Map.of("id", columnStats(1L, 9L, 1234L)))
            )
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaMap,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            new ExternalSchema(List.of(refAttr("id")))
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();

        assertEquals(1, splits.size());
        FileSplit fs = (FileSplit) splits.get(0);
        assertEquals(0, fs.offset());
        assertEquals(80L * 1024 * 1024, fs.length());
        assertNotNull("harvested stats must be stamped onto the split", fs.statistics());
        assertEquals(1234L, fs.statistics().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertEquals("true", fs.config().get(FileSplitProvider.FIRST_SPLIT_KEY));
        assertEquals("true", fs.config().get(FileSplitProvider.LAST_SPLIT_KEY));
        assertNull("single-unit skip is a whole-file split, not a range split", fs.config().get(FileSplitProvider.RANGE_SPLIT_KEY));
        assertEquals("footer must not be re-fetched for a single-unit harvest", 0, discoverCalls.get());
    }

    public void testRangeAwareSingleUnitCacheReconstructedHarvestSkipsDiscovery() {
        AtomicInteger discoverCalls = new AtomicInteger();
        RangeAwareFormatReader mockReader = createMockRangeReader(
            List.of(new SplitRange(100, 400, Map.of("_stats.row_count", 999L))),
            discoverCalls
        );
        FileSplitProvider splitter = splitterFor(mockReader);
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/wide.parquet"), 80L * 1024 * 1024, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");
        // Schema-cache hits store the harvest as flat _stats.* keys, not a live SourceStatistics.
        // Reconstruction from that map must still skip the second footer open.
        Map<String, Object> cached = new HashMap<>();
        cached.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 1234L);
        cached.put(SourceStatisticsSerializer.STATS_READABLE_UNIT_COUNT, 1L);
        cached.put(SourceStatisticsSerializer.columnMinKey("id"), 1L);
        SourceStatistics reconstructed = SourceStatisticsSerializer.extractStatistics(cached).orElseThrow();
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = Map.of(
            entry.path(),
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, reconstructed)
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaMap,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            new ExternalSchema(List.of(refAttr("id")))
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();

        assertEquals(1, splits.size());
        FileSplit fs = (FileSplit) splits.get(0);
        assertEquals(0, fs.offset());
        assertEquals(80L * 1024 * 1024, fs.length());
        assertEquals(1234L, fs.statistics().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertNull(fs.config().get(FileSplitProvider.RANGE_SPLIT_KEY));
        assertEquals(0, discoverCalls.get());
    }

    public void testRangeAwareSingleUnitWithoutColumnStatsDoesNotSkipDiscovery() {
        AtomicInteger discoverCalls = new AtomicInteger();
        RangeAwareFormatReader mockReader = createMockRangeReader(
            List.of(new SplitRange(100, 400, Map.of("_stats.row_count", 999L))),
            discoverCalls
        );
        FileSplitProvider splitter = splitterFor(mockReader);
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/wide.parquet"), 80L * 1024 * 1024, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = Map.of(
            entry.path(),
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, statsWithUnits(1234L, 1))
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaMap,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            new ExternalSchema(List.of(refAttr("id")))
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();

        assertEquals("a slim readableUnitCount of 1 must still open the footer", 1, discoverCalls.get());
        assertEquals(1, splits.size());
        assertEquals("true", ((FileSplit) splits.get(0)).config().get(FileSplitProvider.RANGE_SPLIT_KEY));
    }

    public void testRangeAwareTwoUnitHarvestUsesRangeDiscovery() {
        AtomicInteger discoverCalls = new AtomicInteger();
        RangeAwareFormatReader mockReader = createMockRangeReader(
            List.of(new SplitRange(0, 200, Map.of("_stats.row_count", 400L)), new SplitRange(200, 300, Map.of("_stats.row_count", 600L))),
            discoverCalls
        );
        FileSplitProvider splitter = splitterFor(mockReader);
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/small.parquet"), 500, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = Map.of(
            entry.path(),
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, statsWithUnits(1234L, 2))
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaMap,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            new ExternalSchema(List.of(refAttr("id")))
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();

        assertEquals(1, discoverCalls.get());
        assertEquals(2, splits.size());
        FileSplit first = (FileSplit) splits.get(0);
        FileSplit second = (FileSplit) splits.get(1);
        assertEquals(0, first.offset());
        assertEquals(200, first.length());
        assertEquals(400L, first.statistics().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertEquals(200, second.offset());
        assertEquals(300, second.length());
        assertEquals(600L, second.statistics().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertEquals("true", first.config().get(FileSplitProvider.RANGE_SPLIT_KEY));
        assertEquals("true", second.config().get(FileSplitProvider.RANGE_SPLIT_KEY));
    }

    public void testRangeAwareHarvestWithoutUnitCountUsesDiscovery() {
        AtomicInteger discoverCalls = new AtomicInteger();
        RangeAwareFormatReader mockReader = createMockRangeReader(
            List.of(new SplitRange(100, 400, Map.of("_stats.row_count", 999L))),
            discoverCalls
        );
        FileSplitProvider splitter = splitterFor(mockReader);
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/small.parquet"), 500, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = Map.of(
            entry.path(),
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, statsWithRowCount(1234L))
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaMap,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            new ExternalSchema(List.of(refAttr("id")))
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();

        assertEquals(1, discoverCalls.get());
        assertEquals(1, splits.size());
        assertEquals("true", ((FileSplit) splits.get(0)).config().get(FileSplitProvider.RANGE_SPLIT_KEY));
    }

    public void testRangeAwareWithoutHarvestUsesDiscovery() {
        AtomicInteger discoverCalls = new AtomicInteger();
        RangeAwareFormatReader mockReader = createMockRangeReader(
            List.of(new SplitRange(100, 400, Map.of("_stats.row_count", 999L))),
            discoverCalls
        );
        FileSplitProvider splitter = splitterFor(mockReader);
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/small.parquet"), 500, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = Map.of(
            entry.path(),
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, null)
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaMap,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            new ExternalSchema(List.of(refAttr("id")))
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();

        assertEquals(1, discoverCalls.get());
        assertEquals(1, splits.size());
        FileSplit fs = (FileSplit) splits.get(0);
        assertEquals(100, fs.offset());
        assertEquals(400, fs.length());
        assertEquals("true", fs.config().get(FileSplitProvider.RANGE_SPLIT_KEY));
        assertEquals(999L, fs.statistics().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
    }

    public void testRangeAwareSingleUnitSkipAppliesDeclaredOverlayToHarvestedStats() {
        AtomicInteger discoverCalls = new AtomicInteger();
        RangeAwareFormatReader mockReader = createMockRangeReader(List.of(), discoverCalls);
        FileSplitProvider splitter = splitterFor(mockReader);
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/small.parquet"), 500, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");

        SourceStatistics harvested = statsWithColumns(
            100L,
            1,
            Map.of("id", columnStats(0L, 99L, 100L), "amount", columnStats(5L, null, 100L))
        );
        List<DatasetField> overlaid = List.of(
            datasetColumn("emp_id", DataType.LONG, false),
            datasetColumn("price", DataType.KEYWORD, false)
        );
        Map<String, DataType> inferredTypes = Map.of("id", DataType.LONG, "amount", DataType.LONG);
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = Map.of(
            entry.path(),
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(overlaid), null, harvested, inferredTypes)
        );
        DeclaredReadSpec spec = DeclaredReadSpec.of(Map.of("emp_id", "id", "price", "amount"), Map.of(), Set.of("emp_id", "price"));
        ExternalSchema schema = new ExternalSchema(overlaid);
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaMap,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            schema,
            schema,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            spec
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();

        assertEquals("single-unit file must not re-discover ranges", 0, discoverCalls.get());
        assertEquals(1, splits.size());
        Map<String, Object> stats = ((FileSplit) splits.get(0)).statistics();
        assertEquals(0L, stats.get(SourceStatisticsSerializer.columnMinKey("emp_id")));
        assertEquals(99L, stats.get(SourceStatisticsSerializer.columnMaxKey("emp_id")));
        assertEquals(100L, stats.get(SourceStatisticsSerializer.columnValueCountKey("emp_id")));
        assertNull(stats.get(SourceStatisticsSerializer.columnMinKey("id")));
        assertNull(stats.get(SourceStatisticsSerializer.columnMinKey("price")));
        assertEquals(Boolean.TRUE, stats.get(SourceStatisticsSerializer.columnMinUnservableKey("price")));
        assertNull(stats.get(SourceStatisticsSerializer.columnValueCountKey("price")));
        assertEquals(100L, stats.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
    }

    public void testRangeAwareSingleUnitSkipConvertsLongExtremaWhenReadSchemaIsPinnedToDouble() {
        // Same convert as testRangeAwareSplitsConvertLongExtremaWhenReadSchemaIsPinnedToDouble, on the
        // harvested single-unit path that goes through normalizeSplitStats instead of addRangeAwareSplits.
        long notExactDouble = 9007199254740993L;
        AtomicInteger discoverCalls = new AtomicInteger();
        RangeAwareFormatReader mockReader = createMockRangeReader(List.of(), discoverCalls);
        FileSplitProvider splitter = splitterFor(mockReader);
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/small.parquet"), 500, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet");

        List<DatasetField> pinned = List.of(datasetColumn("v", DataType.DOUBLE, false));
        ExternalSchema unified = new ExternalSchema(pinned);
        SourceStatistics harvested = statsWithColumns(1L, 1, Map.of("v", columnStats(notExactDouble, notExactDouble, 1L)));
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = Map.of(
            entry.path(),
            new SchemaReconciliation.FileSchemaInfo(unified, null, harvested, Map.of("v", DataType.LONG))
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaMap,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            unified,
            unified,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();
        assertEquals("single-unit file must not re-discover ranges", 0, discoverCalls.get());
        assertEquals(1, splits.size());
        Map<String, Object> stats = ((FileSplit) splits.get(0)).statistics();
        assertThat(stats.get(SourceStatisticsSerializer.columnMinKey("v")), instanceOf(Double.class));
        assertEquals(9007199254740992.0, stats.get(SourceStatisticsSerializer.columnMinKey("v")));
        assertEquals(9007199254740992.0, stats.get(SourceStatisticsSerializer.columnMaxKey("v")));
    }

    /**
     * UNION_BY_NAME reads DATETIME and converts afterwards. Aligning against the unified
     * DATE_NANOS type would treat the file as unrepresentable and rewrite {@code value_count = 0}.
     */
    public void testRangeAwareSplitsKeepUnionByNameTemporalWideningStats() {
        Map<String, Object> rawStats = harvestStats("ts", 1000L, 5000L);
        RangeAwareFormatReader mockReader = createMockRangeReader(List.of(new SplitRange(100, 500, rawStats)));
        FileSplitProvider splitter = splitterFor(mockReader);
        List<DatasetField> fileSchema = List.of(datasetColumn("ts", DataType.DATETIME, false));
        ExternalSchema unified = new ExternalSchema(List.of(datasetColumn("ts", DataType.DATE_NANOS, false)));
        SplitDiscoveryContext ctx = singleFileStatsContext(
            "s3://b/part-a.parquet",
            "s3://b/*.parquet",
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(fileSchema), null, null, Map.of("ts", DataType.DATETIME)),
            unified,
            Map.of()
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();
        assertEquals(1, splits.size());
        Map<String, Object> stats = ((FileSplit) splits.get(0)).statistics();
        assertEquals(1_000_000_000L, stats.get(SourceStatisticsSerializer.columnMinKey("ts")));
        assertEquals(5_000_000_000L, stats.get(SourceStatisticsSerializer.columnMaxKey("ts")));
        assertEquals(2L, ((Number) stats.get(SourceStatisticsSerializer.columnValueCountKey("ts"))).longValue());
        assertEquals(0L, ((Number) stats.get(SourceStatisticsSerializer.columnNullCountKey("ts"))).longValue());
        assertEquals(2L, ((Number) stats.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
    }

    public void testRangeAwareSplitsRewriteFirstFileWinsUnrepresentableFooterColumn() {
        Map<String, Object> rawStats = harvestStats("x", -10L, 20L);
        RangeAwareFormatReader mockReader = createMockRangeReader(List.of(new SplitRange(100, 500, rawStats)));
        FileSplitProvider splitter = splitterFor(mockReader);
        ExternalSchema unified = new ExternalSchema(List.of(datasetColumn("x", DataType.INTEGER, false)));
        SplitDiscoveryContext ctx = singleFileStatsContext(
            "s3://b/part-b.parquet",
            "s3://b/*.parquet",
            new SchemaReconciliation.FileSchemaInfo(unified, null, null, Map.of("x", DataType.LONG)),
            unified,
            Map.of("schema_resolution", "first_file_wins")
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();
        assertEquals(1, splits.size());
        Map<String, Object> stats = ((FileSplit) splits.get(0)).statistics();
        assertEquals(0L, stats.get(SourceStatisticsSerializer.columnValueCountKey("x")));
        assertEquals(2L, stats.get(SourceStatisticsSerializer.columnNullCountKey("x")));
        assertNull(stats.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertNull(stats.get(SourceStatisticsSerializer.columnMaxKey("x")));
        assertNull(stats.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
        assertNull(stats.get(SourceStatisticsSerializer.columnMaxUnservableKey("x")));
        assertEquals(2L, ((Number) stats.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
    }

    public void testUnknownFirstFileWinsNativeTypesPublishUnknownCountsNotAllNulls() {
        Map<String, Object> rawStats = harvestStats("x", -10L, 20L);
        RangeAwareFormatReader mockReader = createMockRangeReader(List.of(new SplitRange(100, 500, rawStats)));
        FileSplitProvider splitter = splitterFor(mockReader);
        ExternalSchema unified = new ExternalSchema(List.of(datasetColumn("x", DataType.INTEGER, false)));
        SplitDiscoveryContext ctx = singleFileStatsContext(
            "s3://b/part-b.parquet",
            "s3://b/*.parquet",
            new SchemaReconciliation.FileSchemaInfo(unified, null, null),
            unified,
            Map.of("schema_resolution", "first_file_wins")
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();
        assertEquals(1, splits.size());
        assertUnknownColumnStats(((FileSplit) splits.get(0)).statistics(), "x", 2L);
    }

    public void testUnknownFirstFileWinsNativeTypesSingleUnitSkipPublishesUnknownCounts() {
        AtomicInteger discoverCalls = new AtomicInteger();
        RangeAwareFormatReader mockReader = createMockRangeReader(List.of(), discoverCalls);
        FileSplitProvider splitter = splitterFor(mockReader);
        ExternalSchema unified = new ExternalSchema(List.of(datasetColumn("x", DataType.INTEGER, false)));
        SourceStatistics harvested = statsWithColumns(2L, 1, Map.of("x", columnStats(-10L, 20L, 2L)));
        SplitDiscoveryContext ctx = singleFileStatsContext(
            "s3://b/part-b.parquet",
            "s3://b/*.parquet",
            new SchemaReconciliation.FileSchemaInfo(unified, null, harvested),
            unified,
            Map.of("schema_resolution", "first_file_wins")
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();
        assertEquals("single-unit file must not re-discover ranges", 0, discoverCalls.get());
        assertEquals(1, splits.size());
        assertUnknownColumnStats(((FileSplit) splits.get(0)).statistics(), "x", 2L);
    }

    public void testUnknownFirstFileWinsNativeTypesAsyncDiscoveryPublishesUnknownCounts() throws Exception {
        Map<String, Object> rawStats = harvestStats("x", -10L, 20L);
        RangeAwareFormatReader mockReader = createMockRangeReader(List.of(new SplitRange(100, 500, rawStats)));
        FileSplitProvider splitter = rangeAwareProvider(mockReader, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        ExternalSchema unified = new ExternalSchema(List.of(datasetColumn("x", DataType.INTEGER, false)));
        SplitDiscoveryContext ctx = singleFileStatsContext(
            "s3://b/part-b.parquet",
            "s3://b/*.parquet",
            new SchemaReconciliation.FileSchemaInfo(unified, null, null),
            unified,
            Map.of("schema_resolution", "first_file_wins")
        );

        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        splitter.discoverSplitsAsync(ctx, EsExecutors.DIRECT_EXECUTOR_SERVICE, future);
        List<ExternalSplit> splits = future.actionGet().splits();
        assertEquals(1, splits.size());
        assertUnknownColumnStats(((FileSplit) splits.get(0)).statistics(), "x", 2L);
    }

    public void testUnknownFirstFileWinsNativeTypesCachedRangesPublishUnknownCounts() throws Exception {
        Map<String, Object> rawStats = harvestStats("x", -10L, 20L);
        RangeAwareFormatReader mockReader = createCachedRangeReader(List.of(new SplitRange(0, 2000, rawStats)));
        FileSplitProvider splitter = rangeAwareProvider(mockReader, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        ExternalSchema unified = new ExternalSchema(List.of(datasetColumn("x", DataType.INTEGER, false)));
        SplitDiscoveryContext ctx = singleFileStatsContext(
            "s3://b/part-b.parquet",
            "s3://b/*.parquet",
            new SchemaReconciliation.FileSchemaInfo(unified, null, null),
            unified,
            Map.of("schema_resolution", "first_file_wins")
        );

        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        splitter.discoverSplitsAsync(ctx, EsExecutors.DIRECT_EXECUTOR_SERVICE, future);
        List<ExternalSplit> splits = future.actionGet().splits();
        assertEquals(1, splits.size());
        assertUnknownColumnStats(((FileSplit) splits.get(0)).statistics(), "x", 2L);
    }

    public void testExplicitSingleFileReadDoesNotTreatMissingInferredTypesAsUnknown() {
        Map<String, Object> rawStats = harvestStats("x", -10L, 20L);
        RangeAwareFormatReader mockReader = createMockRangeReader(List.of(new SplitRange(100, 500, rawStats)));
        FileSplitProvider splitter = splitterFor(mockReader);
        ExternalSchema unified = new ExternalSchema(List.of(datasetColumn("x", DataType.INTEGER, false)));
        SplitDiscoveryContext ctx = singleFileStatsContext(
            "s3://b/part-b.parquet",
            "s3://b/part-b.parquet",
            new SchemaReconciliation.FileSchemaInfo(unified, null, null),
            unified,
            Map.of("schema_resolution", "first_file_wins")
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();
        Map<String, Object> stats = ((FileSplit) splits.get(0)).statistics();
        assertEquals(-10L, stats.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertEquals(20L, stats.get(SourceStatisticsSerializer.columnMaxKey("x")));
        assertEquals(2L, stats.get(SourceStatisticsSerializer.columnValueCountKey("x")));
    }

    public void testDeclaredProvenanceDoesNotTreatMissingInferredTypesAsUnknown() {
        Map<String, Object> rawStats = harvestStats("x", -10L, 20L);
        RangeAwareFormatReader mockReader = createMockRangeReader(List.of(new SplitRange(100, 500, rawStats)));
        FileSplitProvider splitter = splitterFor(mockReader);
        ExternalSchema unified = new ExternalSchema(List.of(datasetColumn("x", DataType.INTEGER, false)));
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/part-b.parquet"), 2000, Instant.EPOCH);
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet"),
            Map.of(entry.path(), new SchemaReconciliation.FileSchemaInfo(unified, null, null)),
            Map.of("schema_resolution", "first_file_wins"),
            PartitionMetadata.EMPTY,
            List.of(),
            unified,
            unified,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.of(Map.of(), Map.of(), Set.of(), SchemaProvenance.DECLARED)
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();
        Map<String, Object> stats = ((FileSplit) splits.get(0)).statistics();
        assertEquals(-10L, stats.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertEquals(20L, stats.get(SourceStatisticsSerializer.columnMaxKey("x")));
    }

    public void testUnknownFirstFileWinsRenamePoisonsLogicalSplitColumns() {
        Map<String, Object> rawStats = harvestStats("x", -10L, 20L);
        RangeAwareFormatReader mockReader = createMockRangeReader(List.of(new SplitRange(100, 500, rawStats)));
        FileSplitProvider splitter = splitterFor(mockReader);
        ExternalSchema overlaid = new ExternalSchema(List.of(datasetColumn("y", DataType.INTEGER, false)));
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/part-b.parquet"), 2000, Instant.EPOCH);
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet"),
            Map.of(entry.path(), new SchemaReconciliation.FileSchemaInfo(overlaid, null, null)),
            Map.of("schema_resolution", "first_file_wins"),
            PartitionMetadata.EMPTY,
            List.of(),
            overlaid,
            overlaid,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.of(Map.of("y", "x"), Map.of(), Set.of(), SchemaProvenance.INFERRED)
        );

        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();
        Map<String, Object> stats = ((FileSplit) splits.get(0)).statistics();
        assertUnknownColumnStats(stats, "y", 2L);
        assertNull(stats.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertNull(stats.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
    }

    /**
     * A first_file_wins sibling whose types resolution never captured (cold cache, WHERE skipped the eager
     * harvest), under a declared {@code @timestamp <- start, epoch_second}. The dataset fold is what resolution
     * really builds: {@code overlayDeclaredSchemaOnStats} poisons {@code @timestamp} and drops its counts. The
     * range reports the file's own footer type, so the sibling's seconds rescale and its counts survive the fold.
     */
    public void testFirstFileWinsSiblingFooterLongTypeRescalesDeclaredEpochWithCounts() {
        long rawMin = 1_763_596_800L;
        long rawMax = 1_763_597_100L;
        Map<String, Object> stats = declaredEpochSiblingStats(
            new SplitRange(100, 500, harvestStats("start", rawMin, rawMax), Map.of("start", DataType.LONG))
        );
        assertDeclaredEpochServable(stats, rawMin, rawMax);
    }

    /** As above with an INT32 footer column (Integer bounds): widened to the anchor's LONG, then rescaled. */
    public void testFirstFileWinsSiblingFooterIntegerTypeRescalesDeclaredEpochWithCounts() {
        int rawMin = 1_763_596_800;
        int rawMax = 1_763_597_100;
        Map<String, Object> raw = new HashMap<>(harvestStats("start", rawMin, rawMax));
        raw.put(SourceStatisticsSerializer.columnMinKey("start"), rawMin);
        raw.put(SourceStatisticsSerializer.columnMaxKey("start"), rawMax);
        Map<String, Object> stats = declaredEpochSiblingStats(new SplitRange(100, 500, raw, Map.of("start", DataType.INTEGER)));
        assertDeclaredEpochServable(stats, rawMin, rawMax);
    }

    /** A string footer column carries no epoch ticks: that file's {@code @timestamp} stays unknown. */
    public void testFirstFileWinsSiblingFooterKeywordTypeStaysPoisoned() {
        Map<String, Object> raw = new HashMap<>();
        raw.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        raw.put(SourceStatisticsSerializer.columnMinKey("start"), "1763596800");
        raw.put(SourceStatisticsSerializer.columnMaxKey("start"), "1763597100");
        raw.put(SourceStatisticsSerializer.columnValueCountKey("start"), 2L);
        raw.put(SourceStatisticsSerializer.columnNullCountKey("start"), 0L);
        Map<String, Object> stats = declaredEpochSiblingStats(new SplitRange(100, 500, raw, Map.of("start", DataType.KEYWORD)));
        assertUnknownColumnStats(stats, "@timestamp", 2L);
    }

    /** Without footer types the sibling cannot be proven and stays poisoned (pre-existing behavior). */
    public void testFirstFileWinsSiblingWithoutFooterTypesStaysPoisoned() {
        Map<String, Object> stats = declaredEpochSiblingStats(
            new SplitRange(100, 500, harvestStats("start", 1_763_596_800L, 1_763_597_100L))
        );
        assertUnknownColumnStats(stats, "@timestamp", 2L);
    }

    /** Captured inference wins over the footer types a range reports. */
    public void testCapturedInferenceTakesPrecedenceOverFooterTypes() {
        Map<String, Object> stats = declaredEpochSiblingStats(
            new SplitRange(100, 500, harvestStats("start", 1_763_596_800L, 1_763_597_100L), Map.of("start", DataType.LONG)),
            Map.of("start", DataType.KEYWORD),
            SchemaProvenance.INFERRED
        );
        assertUnknownColumnStats(stats, "@timestamp", 2L);
    }

    /** Footer types only stand in for an unknown first_file_wins sibling; a strict declared read is unchanged. */
    public void testStrictDeclaredReadIgnoresFooterTypes() {
        Map<String, Object> stats = declaredEpochSiblingStats(
            new SplitRange(100, 500, harvestStats("start", 1_763_596_800L, 1_763_597_100L), Map.of("start", DataType.LONG)),
            null,
            SchemaProvenance.DECLARED
        );
        assertUnknownColumnStats(stats, "@timestamp", 2L);
    }

    /**
     * {@code ts} is read from the file column {@code start}, and this file has no {@code start} but has an unrelated
     * column named {@code ts}. The scan reads {@code start}, finds nothing and nulls {@code ts}, so the file's own
     * {@code ts} statistics must not be served for it: not raw, and not rescaled by an epoch format. Declared and
     * inferred provenance alike.
     */
    public void testSplitStatsDoNotServeAFileColumnShadowedByARename() {
        Map<String, Object> shadowOnly = harvestStats("ts", 7L, 9L);
        List<String> served = new ArrayList<>();
        for (SchemaProvenance provenance : SchemaProvenance.values()) {
            for (Map<String, String> formats : List.of(Map.<String, String>of(), Map.of("ts", "epoch_second"))) {
                DataType readType = formats.isEmpty() ? DataType.LONG : DataType.DATETIME;
                Map<String, Object> stats = renamedColumnSplitStats(shadowOnly, Map.of("ts", DataType.LONG), readType, formats, provenance);
                Object min = stats.get(SourceStatisticsSerializer.columnMinKey("ts"));
                Object max = stats.get(SourceStatisticsSerializer.columnMaxKey("ts"));
                Object valueCount = stats.get(SourceStatisticsSerializer.columnValueCountKey("ts"));
                if (min != null || max != null || (valueCount != null && ((Number) valueCount).longValue() != 0L)) {
                    served.add(provenance + " " + formats + " min=" + min + " max=" + max + " value_count=" + valueCount);
                }
            }
        }
        assertEquals(List.of(), served);
    }

    /**
     * With both {@code start} and {@code ts} in the file, {@code ts}'s statistics are {@code start}'s, normalized with
     * {@code start}'s type. The shadowing {@code ts} is a boolean here: had its type been taken as {@code ts}'s, the
     * long statistics would not fit it and {@code COUNT(ts)} would be answered as 0.
     */
    public void testSplitStatsServeTheRenameSourceOverAShadowingColumn() {
        Map<String, Object> both = harvestStats("start", 100L, 200L);
        both.putAll(harvestStats("ts", 7L, 9L));
        // Ordered so the shadowing column's type comes last: a lookup that inverts the renames lets it overwrite ts's type.
        Map<String, DataType> fileTypes = new LinkedHashMap<>();
        fileTypes.put("start", DataType.LONG);
        fileTypes.put("ts", DataType.BOOLEAN);
        for (SchemaProvenance provenance : SchemaProvenance.values()) {
            Map<String, Object> stats = renamedColumnSplitStats(both, fileTypes, DataType.LONG, Map.of(), provenance);
            assertEquals(provenance.toString(), 100L, stats.get(SourceStatisticsSerializer.columnMinKey("ts")));
            assertEquals(provenance.toString(), 200L, stats.get(SourceStatisticsSerializer.columnMaxKey("ts")));
            assertEquals(provenance.toString(), 2L, ((Number) stats.get(SourceStatisticsSerializer.columnValueCountKey("ts"))).longValue());
            stats = renamedColumnSplitStats(both, fileTypes, DataType.DATETIME, Map.of("ts", "epoch_second"), provenance);
            assertEquals(provenance.toString(), 100_000L, stats.get(SourceStatisticsSerializer.columnMinKey("ts")));
            assertEquals(provenance.toString(), 200_000L, stats.get(SourceStatisticsSerializer.columnMaxKey("ts")));
        }
    }

    /**
     * {@code ts} is declared {@code epoch_second} and read from {@code start}, which this file stores as a double, so
     * {@code start} cannot be rescaled and {@code ts} stays poisoned. The file also has a long column named {@code ts}.
     * That column must not prove {@code ts} rescalable: if it did, {@code start}'s raw seconds would be served as
     * {@code ts}'s millisecond extrema.
     */
    public void testSplitStatsShadowDoesNotUnpoisonAnUnscalableRenameSource() {
        Map<String, Object> both = harvestStats("ts", 7L, 9L);
        both.put(SourceStatisticsSerializer.columnMinKey("start"), 100.0);
        both.put(SourceStatisticsSerializer.columnMaxKey("start"), 200.0);
        both.put(SourceStatisticsSerializer.columnValueCountKey("start"), 2L);
        both.put(SourceStatisticsSerializer.columnNullCountKey("start"), 0L);
        Map<String, DataType> fileTypes = Map.of("start", DataType.DOUBLE, "ts", DataType.LONG);
        for (SchemaProvenance provenance : SchemaProvenance.values()) {
            Map<String, Object> stats = renamedColumnSplitStats(
                both,
                fileTypes,
                DataType.DATETIME,
                Map.of("ts", "epoch_second"),
                provenance
            );
            assertNull(provenance.toString(), stats.get(SourceStatisticsSerializer.columnMinKey("ts")));
            assertNull(provenance.toString(), stats.get(SourceStatisticsSerializer.columnMaxKey("ts")));
        }
    }

    /** Split statistics of one file whose read schema is {@code ts}, read from the file column {@code start}. */
    private static Map<String, Object> renamedColumnSplitStats(
        Map<String, Object> harvest,
        Map<String, DataType> fileTypes,
        DataType readType,
        Map<String, String> formats,
        SchemaProvenance provenance
    ) {
        FileSplitProvider splitter = splitterFor(createMockRangeReader(List.of(new SplitRange(100, 500, harvest))));
        ExternalSchema schema = new ExternalSchema(List.of(datasetColumn("ts", readType, false)));
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/b.parquet"), 2000, Instant.EPOCH);
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet"),
            Map.of(entry.path(), new SchemaReconciliation.FileSchemaInfo(schema, null, null, fileTypes)),
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            schema,
            schema,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.of(Map.of("ts", "start"), formats, Set.of("ts"), provenance)
        );
        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();
        assertEquals(1, splits.size());
        return ((FileSplit) splits.get(0)).statistics();
    }

    private static Map<String, Object> declaredEpochSiblingStats(SplitRange range) {
        return declaredEpochSiblingStats(range, null, SchemaProvenance.INFERRED);
    }

    private static Map<String, Object> declaredEpochSiblingStats(
        SplitRange range,
        Map<String, DataType> capturedTypes,
        SchemaProvenance provenance
    ) {
        FileSplitProvider splitter = splitterFor(createMockRangeReader(List.of(range)));
        List<DatasetField> overlaid = List.of(datasetColumn("@timestamp", DataType.DATETIME, false));
        ExternalSchema schema = new ExternalSchema(overlaid);
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/part-b.parquet"), 2000, Instant.EPOCH);
        // The anchor's harvest, overlaid exactly as resolution does for a declared date format it cannot rescale.
        Map<String, Object> folded = SourceStatisticsSerializer.overlayDeclaredSchemaOnStats(
            harvestStats("start", 1_763_596_000L, 1_763_596_700L),
            Map.of("start", "@timestamp"),
            Set.of("@timestamp")
        );
        SourceMetadata metadata = new SimpleSourceMetadata(overlaid, "parquet", "s3://b/*.parquet", null, null, folded, Map.of());
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            metadata,
            GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet"),
            Map.of(entry.path(), new SchemaReconciliation.FileSchemaInfo(schema, null, null, capturedTypes)),
            Map.of("schema_resolution", "first_file_wins"),
            PartitionMetadata.EMPTY,
            List.of(),
            schema,
            schema,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.of(Map.of("@timestamp", "start"), Map.of("@timestamp", "epoch_second"), Set.of("@timestamp"), provenance)
        );
        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();
        assertEquals(1, splits.size());
        return ((FileSplit) splits.get(0)).statistics();
    }

    private static void assertDeclaredEpochServable(Map<String, Object> stats, long rawMin, long rawMax) {
        assertEquals(rawMin * 1_000L, stats.get(SourceStatisticsSerializer.columnMinKey("@timestamp")));
        assertEquals(rawMax * 1_000L, stats.get(SourceStatisticsSerializer.columnMaxKey("@timestamp")));
        assertNull(stats.get(SourceStatisticsSerializer.columnMinUnservableKey("@timestamp")));
        assertNull(stats.get(SourceStatisticsSerializer.columnMaxUnservableKey("@timestamp")));
        assertEquals(2L, ((Number) stats.get(SourceStatisticsSerializer.columnValueCountKey("@timestamp"))).longValue());
        assertEquals(0L, ((Number) stats.get(SourceStatisticsSerializer.columnNullCountKey("@timestamp"))).longValue());
        assertNull(stats.get(SourceStatisticsSerializer.columnMinKey("start")));
    }

    public void testUnknownPartitionedFirstFileWinsRenamePoisonsOnlyPhysicalColumns() {
        Map<String, Object> rawStats = harvestStats("x", -10L, 20L);
        rawStats.putAll(harvestStats("year", 1990L, 2000L));
        RangeAwareFormatReader mockReader = createMockRangeReader(List.of(new SplitRange(100, 500, rawStats)));
        ExternalSchema fileSchema = new ExternalSchema(
            List.of(datasetColumn("year", DataType.LONG, false), datasetColumn("y", DataType.INTEGER, false))
        );
        ExternalSchema dataSchema = new ExternalSchema(List.of(datasetColumn("y", DataType.INTEGER, false)));
        ExternalSchema querySchema = new ExternalSchema(
            List.of(
                datasetColumn("y", DataType.INTEGER, false),
                datasetColumn("year", DataType.INTEGER, false),
                datasetColumn("month", DataType.INTEGER, false)
            )
        );
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/year=2024/month=01/part-b.parquet"), 2000, Instant.EPOCH);
        PartitionMetadata partitions = new PartitionMetadata(
            Map.of("year", DataType.INTEGER, "month", DataType.INTEGER),
            Map.of(entry.path(), Map.of("year", 2024, "month", 1))
        );
        ColumnMapping mapping = new ColumnMapping(new int[] { 1 }, null);
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            GlobExpander.fileListOf(List.of(entry), "s3://b/year=*/month=*/*.parquet", partitions),
            Map.of(entry.path(), new SchemaReconciliation.FileSchemaInfo(fileSchema, mapping, null)),
            Map.of("schema_resolution", "first_file_wins"),
            partitions,
            List.of(),
            querySchema,
            dataSchema,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.of(Map.of("y", "x"), Map.of(), Set.of("y"))
        );

        List<ExternalSplit> splits = splitterFor(mockReader).discoverSplits(ctx).splits();
        assertEquals(1, splits.size());
        FileSplit split = (FileSplit) splits.get(0);
        Map<String, Object> stats = split.statistics();
        assertUnknownColumnStats(stats, "y", 2L);
        assertUnknownColumnStats(stats, "year", 2L);
        assertNull(stats.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertNull(stats.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
        assertNull(stats.get(SourceStatisticsSerializer.columnMinUnservableKey("month")));
        assertEquals(2024, split.partitionValues().get("year"));
        assertEquals(1, split.partitionValues().get("month"));
        assertEquals(-10L, rawStats.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertEquals(1990L, rawStats.get(SourceStatisticsSerializer.columnMinKey("year")));
    }

    /**
     * An extensionless object with {@code format: parquet} still applies the footer rewrite;
     * implicit-nulls come from the configured reader, not the filename extension.
     */
    public void testCachedExtensionlessSplitsRewriteUnrepresentableFooterColumn() throws Exception {
        Map<String, Object> rawStats = harvestStats("x", -10L, 20L);
        RangeAwareFormatReader mockReader = createCachedRangeReader(List.of(new SplitRange(0, 2000, rawStats)));
        FileSplitProvider splitter = rangeAwareProvider(mockReader, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        ExternalSchema unified = new ExternalSchema(List.of(datasetColumn("x", DataType.INTEGER, false)));
        SplitDiscoveryContext ctx = singleFileStatsContext(
            "s3://b/part-b",
            "s3://b/part-b",
            new SchemaReconciliation.FileSchemaInfo(unified, null, null, Map.of("x", DataType.LONG)),
            unified,
            Map.of(FormatNameResolver.CONFIG_FORMAT, "parquet")
        );

        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        splitter.discoverSplitsAsync(ctx, EsExecutors.DIRECT_EXECUTOR_SERVICE, future);
        List<ExternalSplit> splits = future.actionGet(30, TimeUnit.SECONDS).splits();
        assertEquals(1, splits.size());
        Map<String, Object> stats = ((FileSplit) splits.get(0)).statistics();
        assertEquals(0L, stats.get(SourceStatisticsSerializer.columnValueCountKey("x")));
        assertEquals(2L, stats.get(SourceStatisticsSerializer.columnNullCountKey("x")));
        assertNull(stats.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertNull(stats.get(SourceStatisticsSerializer.columnMaxKey("x")));
        assertNull(stats.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
        assertNull(stats.get(SourceStatisticsSerializer.columnMaxUnservableKey("x")));
        assertEquals(2L, ((Number) stats.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
    }

    /**
     * Physical INT64 with mixed valid and invalid IPv4 values declared as {@code ip} must publish
     * unknown counts and numeric bounds across {@code normalizeSplitStats} branches, never zero
     * non-null values.
     */
    public void testDeclaredLongToIpMixedRangeStatsStayUnknownAndNotAllNull() throws Exception {
        Map<String, Object> rawStats = harvestStats("ip", -1L, 4_294_967_296L);
        ExternalSchema ipSchema = new ExternalSchema(List.of(datasetColumn("ip", DataType.IP, false)));
        DeclaredReadSpec declaredSpec = DeclaredReadSpec.of(Map.of(), Map.of(), Set.of("ip"));
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/part-a.parquet"), 2000, Instant.EPOCH);
        Map<String, DataType> inferred = Map.of("ip", DataType.LONG);

        // 1. Sync range-aware discovery (normalizeSplitStats declared-overlay branch).
        RangeAwareFormatReader syncReader = createMockRangeReader(
            List.of(new SplitRange(100, 500, rawStats)),
            () -> {},
            new AtomicInteger(),
            false,
            (from, to) -> from == DataType.LONG && to == DataType.IP
        );
        SplitDiscoveryContext syncCtx = new SplitDiscoveryContext(
            null,
            GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet"),
            Map.of(entry.path(), new SchemaReconciliation.FileSchemaInfo(ipSchema, null, null, inferred)),
            Map.of("schema_resolution", "first_file_wins"),
            PartitionMetadata.EMPTY,
            List.of(),
            ipSchema,
            ipSchema,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            declaredSpec
        );
        Map<String, Object> syncStats = ((FileSplit) splitterFor(syncReader).discoverSplits(syncCtx).splits().get(0)).statistics();
        assertUnknownColumnStats(syncStats, "ip", 2L);
        assertNull("sync split must not claim 0 non-null values", syncStats.get(SourceStatisticsSerializer.columnValueCountKey("ip")));

        // 2. Cached range path (planResultFromCachedRanges -> addRangeAwareSplits -> normalizeSplitStats).
        RangeAwareFormatReader cachedReader = createMockRangeReader(
            List.of(new SplitRange(0, 2000, rawStats)),
            () -> {},
            new AtomicInteger(),
            true,
            (from, to) -> from == DataType.LONG && to == DataType.IP
        );
        PlainActionFuture<SplitDiscoveryResult> cachedFuture = new PlainActionFuture<>();
        rangeAwareProvider(cachedReader, EsExecutors.DIRECT_EXECUTOR_SERVICE).discoverSplitsAsync(
            syncCtx,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            cachedFuture
        );
        Map<String, Object> cachedStats = ((FileSplit) cachedFuture.actionGet(30, TimeUnit.SECONDS).splits().get(0)).statistics();
        assertUnknownColumnStats(cachedStats, "ip", 2L);
        assertNull("cached split must not claim 0 non-null values", cachedStats.get(SourceStatisticsSerializer.columnValueCountKey("ip")));

        // 3. Unreconciled early-return branch (readSchema != null, reconciledSchema == null) with poisoned fold metadata.
        Map<String, Object> poisonedFold = SourceStatisticsSerializer.overlayDeclaredSchemaOnStats(rawStats, Map.of(), Set.of("ip"));
        SourceMetadata foldedMeta = new SimpleSourceMetadata(
            ipSchema.attributes(),
            "parquet",
            "s3://b/*.parquet",
            null,
            null,
            poisonedFold,
            Map.of()
        );
        SplitDiscoveryContext noReconciledCtx = new SplitDiscoveryContext(
            foldedMeta,
            GlobExpander.fileListOf(List.of(entry), "s3://b/*.parquet"),
            Map.of(entry.path(), new SchemaReconciliation.FileSchemaInfo(ipSchema, null, null, inferred)),
            Map.of("schema_resolution", "first_file_wins"),
            PartitionMetadata.EMPTY,
            List.of(),
            ipSchema,
            null,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            declaredSpec
        );
        RangeAwareFormatReader noReconciledReader = createMockRangeReader(
            List.of(new SplitRange(100, 500, rawStats)),
            () -> {},
            new AtomicInteger(),
            false,
            (from, to) -> from == DataType.LONG && to == DataType.IP
        );
        Map<String, Object> earlyStats = ((FileSplit) splitterFor(noReconciledReader).discoverSplits(noReconciledCtx).splits().get(0))
            .statistics();
        assertUnknownColumnStats(earlyStats, "ip", 2L);
        assertNull(
            "early-branch split must not claim 0 non-null values",
            earlyStats.get(SourceStatisticsSerializer.columnValueCountKey("ip"))
        );
    }

    private static Map<String, Object> harvestStats(String column, long min, long max) {
        Map<String, Object> rawStats = new HashMap<>();
        rawStats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        rawStats.put(SourceStatisticsSerializer.columnMinKey(column), min);
        rawStats.put(SourceStatisticsSerializer.columnMaxKey(column), max);
        rawStats.put(SourceStatisticsSerializer.columnValueCountKey(column), 2L);
        rawStats.put(SourceStatisticsSerializer.columnNullCountKey(column), 0L);
        return rawStats;
    }

    private static void assertUnknownColumnStats(Map<String, Object> stats, String column, long rowCount) {
        assertNull(stats.get(SourceStatisticsSerializer.columnValueCountKey(column)));
        assertNull(stats.get(SourceStatisticsSerializer.columnNullCountKey(column)));
        assertNull(stats.get(SourceStatisticsSerializer.columnMinKey(column)));
        assertNull(stats.get(SourceStatisticsSerializer.columnMaxKey(column)));
        assertEquals(Boolean.TRUE, stats.get(SourceStatisticsSerializer.columnMinUnservableKey(column)));
        assertEquals(Boolean.TRUE, stats.get(SourceStatisticsSerializer.columnMaxUnservableKey(column)));
        assertEquals(rowCount, ((Number) stats.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
    }

    private static SplitDiscoveryContext singleFileStatsContext(
        String path,
        String glob,
        SchemaReconciliation.FileSchemaInfo info,
        ExternalSchema unified,
        Map<String, Object> config
    ) {
        StorageEntry entry = new StorageEntry(StoragePath.of(path), 2000, Instant.EPOCH);
        return new SplitDiscoveryContext(
            null,
            GlobExpander.fileListOf(List.of(entry), glob),
            Map.of(entry.path(), info),
            config,
            PartitionMetadata.EMPTY,
            List.of(),
            unified,
            unified,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE
        );
    }

    private static FileSplitProvider splitterFor(RangeAwareFormatReader reader) {
        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy("parquet", (s, bf) -> reader, Settings.EMPTY, null);
        formatRegistry.byName("parquet");
        return new FileSplitProvider(
            FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
            new DecompressionCodecRegistry(),
            createMockStorageRegistry(),
            formatRegistry,
            Settings.EMPTY
        );
    }

    private static SourceStatistics statsWithRowCount(long rowCount) {
        return statsWithUnits(rowCount, -1);
    }

    private static SourceStatistics statsWithUnits(long rowCount, long unitCount) {
        return statsWithColumns(rowCount, unitCount, Map.of());
    }

    private static SourceStatistics statsWithColumns(
        long rowCount,
        long unitCount,
        Map<String, SourceStatistics.ColumnStatistics> columns
    ) {
        return new SourceStatistics() {
            @Override
            public OptionalLong rowCount() {
                return OptionalLong.of(rowCount);
            }

            @Override
            public OptionalLong sizeInBytes() {
                return OptionalLong.empty();
            }

            @Override
            public OptionalLong readableUnitCount() {
                return unitCount >= 0 ? OptionalLong.of(unitCount) : OptionalLong.empty();
            }

            @Override
            public Optional<Map<String, ColumnStatistics>> columnStatistics() {
                return columns.isEmpty() ? Optional.empty() : Optional.of(columns);
            }
        };
    }

    private static SourceStatistics.ColumnStatistics columnStats(Object min, Object max, Long valueCount) {
        return new SourceStatistics.ColumnStatistics() {
            @Override
            public OptionalLong nullCount() {
                return OptionalLong.empty();
            }

            @Override
            public OptionalLong valueCount() {
                return valueCount == null ? OptionalLong.empty() : OptionalLong.of(valueCount);
            }

            @Override
            public OptionalLong distinctCount() {
                return OptionalLong.empty();
            }

            @Override
            public Optional<Object> minValue() {
                return Optional.ofNullable(min);
            }

            @Override
            public Optional<Object> maxValue() {
                return Optional.ofNullable(max);
            }
        };
    }

    public void testMultiFileEachSingleRowGroupProducesSplitsWithStats() {
        SplitRange range1 = new SplitRange(4, 496, Map.of("_stats.row_count", 500L));
        SplitRange range2 = new SplitRange(4, 296, Map.of("_stats.row_count", 300L));
        SplitRange range3 = new SplitRange(4, 196, Map.of("_stats.row_count", 200L));

        RangeAwareFormatReader mockReader = new RangeAwareFormatReader() {

            private int callCount = 0;
            private final List<List<SplitRange>> perFileRanges = List.of(List.of(range1), List.of(range2), List.of(range3));

            @Override
            public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
                return Configured.empty(this);
            }

            @Override
            public List<SplitRange> discoverSplitRanges(StorageObject object) {
                return perFileRanges.get(callCount++);
            }

            @Override
            public CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) {
                throw new UnsupportedOperationException();
            }

            @Override
            public SourceMetadata metadata(StorageObject object) {
                throw new UnsupportedOperationException();
            }

            @Override
            public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
                throw new UnsupportedOperationException();
            }

            @Override
            public String formatName() {
                return "parquet";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".parquet");
            }

            @Override
            public RowPositionStrategy rowPositionStrategy() {
                return PassThroughRowPositionStrategy.INSTANCE;
            }

            @Override
            public void close() {}
        };

        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy("parquet", (s, bf) -> mockReader, Settings.EMPTY, null);
        formatRegistry.byName("parquet");

        StorageProviderRegistry storageRegistry = createMockStorageRegistry();

        FileSplitProvider splitter = new FileSplitProvider(
            FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
            new DecompressionCodecRegistry(),
            storageRegistry,
            formatRegistry,
            Settings.EMPTY
        );

        FileList fileList = GlobExpander.fileListOf(
            List.of(
                new StorageEntry(StoragePath.of("s3://b/file1.parquet"), 500, Instant.EPOCH),
                new StorageEntry(StoragePath.of("s3://b/file2.parquet"), 300, Instant.EPOCH),
                new StorageEntry(StoragePath.of("s3://b/file3.parquet"), 200, Instant.EPOCH)
            ),
            "s3://b/*.parquet"
        );

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();

        assertEquals("Each file should produce one split", 3, splits.size());
        long totalRowCount = 0;
        for (ExternalSplit split : splits) {
            FileSplit fs = (FileSplit) split;
            assertNotNull("Each split should have stats", fs.statistics());
            assertNotNull("Each split should have row count", fs.statistics().get("_stats.row_count"));
            totalRowCount += ((Number) fs.statistics().get("_stats.row_count")).longValue();
        }
        assertEquals("Total row count across splits should be sum of all files", 1000L, totalRowCount);
    }

    public void testDiscoverSplitsDropsMinMaxMissesAndFlagsExhaustivePrune() {
        Map<String, Object> low = new HashMap<>();
        low.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 10L);
        low.put(SourceStatisticsSerializer.columnMinKey("age"), 1);
        low.put(SourceStatisticsSerializer.columnMaxKey("age"), 10);
        low.put(SourceStatisticsSerializer.columnNullCountKey("age"), 0L);
        low.put(SourceStatisticsSerializer.columnValueCountKey("age"), 10L);
        Map<String, Object> high = new HashMap<>();
        high.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 10L);
        high.put(SourceStatisticsSerializer.columnMinKey("age"), 100);
        high.put(SourceStatisticsSerializer.columnMaxKey("age"), 110);
        high.put(SourceStatisticsSerializer.columnNullCountKey("age"), 0L);
        high.put(SourceStatisticsSerializer.columnValueCountKey("age"), 10L);

        Map<String, List<SplitRange>> perFile = Map.of(
            "low.parquet",
            List.of(new SplitRange(0, 200, low), new SplitRange(200, 200, low)),
            "high.parquet",
            List.of(new SplitRange(0, 300, high))
        );
        RangeAwareFormatReader mockReader = new RangeAwareFormatReader() {
            @Override
            public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
                return Configured.empty(this);
            }

            @Override
            public List<SplitRange> discoverSplitRanges(StorageObject object) {
                return perFile.get(object.path().objectName());
            }

            @Override
            public CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) {
                throw new UnsupportedOperationException();
            }

            @Override
            public SourceMetadata metadata(StorageObject object) {
                throw new UnsupportedOperationException();
            }

            @Override
            public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
                throw new UnsupportedOperationException();
            }

            @Override
            public String formatName() {
                return "parquet";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".parquet");
            }

            @Override
            public RowPositionStrategy rowPositionStrategy() {
                return PassThroughRowPositionStrategy.INSTANCE;
            }

            @Override
            public void close() {}
        };
        FileSplitProvider splitter = splitterFor(mockReader);
        StoragePath lowPath = StoragePath.of("s3://b/low.parquet");
        StoragePath highPath = StoragePath.of("s3://b/high.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(lowPath, 400, Instant.EPOCH), new StorageEntry(highPath, 300, Instant.EPOCH)),
            "s3://b/*.parquet"
        );
        Expression filter = new GreaterThan(SRC, fieldAttr("age"), intLiteral(50), null);
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of(filter));
        SplitDiscoveryResult result = splitter.discoverSplits(ctx);

        assertEquals(1, result.splits().size());
        assertEquals(highPath, ((FileSplit) result.splits().get(0)).path());
        assertEquals(1, result.filesScanned());
        assertFalse(result.exhaustivelyPruned());

        Expression none = new GreaterThan(SRC, fieldAttr("age"), intLiteral(1000), null);
        SplitDiscoveryResult empty = splitter.discoverSplits(
            new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of(none))
        );
        assertTrue(empty.splits().isEmpty());
        assertEquals(0, empty.filesScanned());
        assertTrue("every planned range missed the filter on a complete listing", empty.exhaustivelyPruned());
    }

    /**
     * The invariant this class must not lose: a listing that covers part of a dataset is the schema's answer, never
     * the query's file set. Resolution hands one over under {@code first_file_wins}, where one file defines the
     * columns, and split discovery has to discover the rest for itself.
     * <p>
     * Every reader of the file set inside this class takes it from the context, so the resolved set is put back on
     * the context once rather than held in a local: a reader left on the handed context would plan the prefix and
     * the query would answer from part of the dataset without saying so. That is not a hypothetical — it shipped in
     * this branch and a dataset of 90,567 files answered from 1,000 of them, which no test caught because a unit
     * test's listing is never a prefix. These two are that test.
     */
    public void testAPrefixIsNeverUsedAsTheQuerysFileSet() {
        List<StorageEntry> prefix = List.of(new StorageEntry(StoragePath.of("s3://b/data-0.parquet"), 2000, Instant.EPOCH));
        SplitDiscoveryContext handed = rangeAwareContext(1).withScanFileSet(GlobExpander.truncatedFileListOf(prefix, "s3://b/*.parquet"));
        FileSplitProvider provider = rangeAwareProvider(createMockRangeReader(List.of(new SplitRange(0, 2000))), null);

        // No storage provider is reachable here, so the files beyond the prefix cannot be discovered. Refusing is
        // the point: the alternative is scanning the prefix and calling it the dataset.
        IllegalStateException e = expectThrows(IllegalStateException.class, () -> provider.discoverSplits(handed));
        assertThat(e.getMessage(), containsString("cannot discover the files for"));
        assertThat(e.getMessage(), containsString("covers part of the dataset"));
    }

    /**
     * The shape no unit test here could see before: a prefix with files beyond it, and a provider that can find
     * them. Discovering them is only half of it — each has to be read as the dataset says it is read, and the two
     * things resolution derives per file it derived over the listing it held. A file it never saw has no partition
     * value, so a path-derived column reads null for every one of its rows, and no read schema, so it is parsed as
     * itself instead of as the anchor every {@code first_file_wins} file is pinned to.
     */
    public void testFilesPastThePrefixAreReadAsTheDatasetRatherThanAsThemselves() {
        int folders = 10;
        Map<String, byte[]> payloads = new HashMap<>();
        List<StorageEntry> everyFile = new ArrayList<>();
        for (int i = 0; i < folders; i++) {
            String objectName = "data-" + i + ".parquet";
            payloads.put(objectName, new byte[2000]);
            everyFile.add(new StorageEntry(StoragePath.of("s3://b/hour=" + i + "/" + objectName), 2000, Instant.EPOCH));
        }
        // What resolution held: one file, and everything it could derive from one file.
        List<StorageEntry> prefix = List.of(everyFile.get(0));
        PartitionMetadata overThePrefix = HivePartitionDetector.INSTANCE.detect(prefix, w -> {});
        ExternalSchema anchor = new ExternalSchema(
            List.of(datasetColumn("v", DataType.LONG, false), datasetColumn("hour", DataType.INTEGER, false))
        );
        SplitDiscoveryContext handed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(anchor.attributes(), "parquet", "s3://b/" + "**/*.parquet"),
            GlobExpander.truncatedFileListOf(prefix, "s3://b/" + "**/*.parquet"),
            Map.of(prefix.get(0).path(), new SchemaReconciliation.FileSchemaInfo(anchor, null, null)),
            Map.of(),
            overThePrefix,
            List.of(),
            ExternalSchema.EMPTY
        );
        FileSplitProvider provider = rangeAwareProvider(
            createMockRangeReader(List.of(new SplitRange(0, 2000))),
            null,
            Settings.EMPTY,
            createMultiFileStorageRegistry(payloads, null, everyFile)
        );

        SplitDiscoveryResult result = provider.discoverSplits(handed);

        Set<StoragePath> planned = new HashSet<>();
        Set<Object> hours = new HashSet<>();
        for (ExternalSplit split : result.splits()) {
            FileSplit file = (FileSplit) split;
            planned.add(file.path());
            assertEquals("a file past the prefix is read under the dataset's schema, not its own", anchor.attributes(), file.readSchema());
            hours.add(file.partitionValues().get("hour"));
        }
        assertEquals("every file of the dataset was planned, not just the prefix", folders, planned.size());
        assertFalse("every file knows its own partition value, including the nine nobody resolved", hours.contains(null));
        assertEquals("and each of them is its own folder's value", folders, hours.size());
    }

    /**
     * A partition value the dataset's own type cannot hold reads null, and must not do so quietly.
     * <p>
     * The type is inferred at resolution over the paths that listing saw. Here that is one folder of digits, so
     * {@code hour} is a number; a {@code hour=unknown} folder past the prefix has no value under that type. The
     * plan's attributes are already built from it, so nothing here can widen it — what this pins is that the file
     * reading null for the column is accounted for in the log rather than left for someone to find in the results.
     */
    public void testAPartitionValueThatDoesNotFitIsNotDroppedSilently() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        List<StorageEntry> everyFile = new ArrayList<>();
        for (String folder : List.of("00", "01", "unknown")) {
            String objectName = "part-" + folder + ".parquet";
            payloads.put(objectName, new byte[2000]);
            everyFile.add(new StorageEntry(StoragePath.of("s3://b/hour=" + folder + "/" + objectName), 2000, Instant.EPOCH));
        }
        List<StorageEntry> prefix = List.of(everyFile.get(0));
        PartitionMetadata overThePrefix = HivePartitionDetector.INSTANCE.detect(prefix, w -> {});
        assertEquals("the sampled folder types the column as a number", DataType.INTEGER, overThePrefix.partitionColumns().get("hour"));

        ExternalSchema anchor = new ExternalSchema(List.of(datasetColumn("v", DataType.LONG, false)));
        SplitDiscoveryContext handed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(anchor.attributes(), "parquet", "s3://b/" + "**/*.parquet"),
            GlobExpander.truncatedFileListOf(prefix, "s3://b/" + "**/*.parquet"),
            Map.of(prefix.get(0).path(), new SchemaReconciliation.FileSchemaInfo(anchor, null, null)),
            Map.of(),
            overThePrefix,
            List.of(),
            ExternalSchema.EMPTY
        );
        FileSplitProvider provider = rangeAwareProvider(
            createMockRangeReader(List.of(new SplitRange(0, 2000))),
            null,
            Settings.EMPTY,
            createMultiFileStorageRegistry(payloads, null, everyFile)
        );

        MockLog.assertThatLogger(
            () -> provider.discoverSplits(handed),
            FileSplitProvider.class,
            new MockLog.SeenEventExpectation(
                "the folder that does not fit is named",
                FileSplitProvider.class.getCanonicalName(),
                Level.WARN,
                "*do not fit the type the sample produced*hour=unknown*partition_sample_size*"
            )
        );
    }

    /**
     * A declared type is the dataset's, not the sample's. An unfit folder past a bounded first-file-wins listing is
     * named against {@code partition_types}. Raising {@code partition_sample_size} would not change that type.
     */
    public void testDeclaredPartitionTypeThatDoesNotFitNamesPartitionTypes() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        List<StorageEntry> everyFile = new ArrayList<>();
        for (String folder : List.of("00", "unknown")) {
            String objectName = "part-" + folder + ".parquet";
            payloads.put(objectName, new byte[2000]);
            everyFile.add(new StorageEntry(StoragePath.of("s3://b/hour=" + folder + "/" + objectName), 2000, Instant.EPOCH));
        }
        List<StorageEntry> prefix = List.of(everyFile.get(0));
        Map<String, Object> config = Map.of(
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            "hive",
            PartitionConfig.CONFIG_PARTITION_TYPES,
            "hour:integer"
        );
        PartitionMetadata overThePrefix = HivePartitionDetector.of(PartitionConfig.fromConfig(config).declaredTypes())
            .detect(prefix, w -> {});
        assertEquals(DataType.INTEGER, overThePrefix.partitionColumns().get("hour"));

        ExternalSchema anchor = new ExternalSchema(List.of(datasetColumn("v", DataType.LONG, false)));
        SplitDiscoveryContext handed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(anchor.attributes(), "parquet", "s3://b/" + "**/*.parquet"),
            GlobExpander.truncatedFileListOf(prefix, "s3://b/" + "**/*.parquet"),
            Map.of(prefix.get(0).path(), new SchemaReconciliation.FileSchemaInfo(anchor, null, null)),
            config,
            overThePrefix,
            List.of(),
            ExternalSchema.EMPTY
        );
        FileSplitProvider provider = rangeAwareProvider(
            createMockRangeReader(List.of(new SplitRange(0, 2000))),
            null,
            Settings.EMPTY,
            createMultiFileStorageRegistry(payloads, null, everyFile)
        );

        SplitDiscoveryResult result = provider.discoverSplits(handed);

        assertThat(result.warnings(), hasSize(1));
        assertThat(result.warnings().get(0), containsString("partition_types"));
        assertThat(result.warnings().get(0), containsString("hour=unknown"));
        assertThat(result.warnings().get(0), not(containsString("partition_sample_size")));
    }

    /**
     * When paths past the sample do not share the sample's partition key set, detection over the full listing
     * answers nothing — a detector answers all or nothing — while rebinding still keeps values on conforming
     * paths ({@code hour=00/part-a.parquet}). The missing path ({@code loose/part-b.parquet}) must still emit
     * a warning naming the column and file rather than dropping it silently or claiming every row reads null.
     */
    public void testPartitionColumnsTheFullListingDoesNotShareAreNotDroppedSilently() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        List<StorageEntry> everyFile = new ArrayList<>();
        // The sampled file sits under hour=00; the one past it sits under no partition folder at all.
        everyFile.add(new StorageEntry(StoragePath.of("s3://b/hour=00/part-a.parquet"), 2000, Instant.EPOCH));
        everyFile.add(new StorageEntry(StoragePath.of("s3://b/loose/part-b.parquet"), 2000, Instant.EPOCH));
        payloads.put("part-a.parquet", new byte[2000]);
        payloads.put("part-b.parquet", new byte[2000]);

        List<StorageEntry> prefix = List.of(everyFile.get(0));
        PartitionMetadata overThePrefix = HivePartitionDetector.INSTANCE.detect(prefix, w -> {});
        assertFalse("the sample does detect a partition column", overThePrefix.isEmpty());

        ExternalSchema anchor = new ExternalSchema(List.of(datasetColumn("v", DataType.LONG, false)));
        SplitDiscoveryContext handed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(anchor.attributes(), "parquet", "s3://b/" + "**/*.parquet"),
            GlobExpander.truncatedFileListOf(prefix, "s3://b/" + "**/*.parquet"),
            Map.of(prefix.get(0).path(), new SchemaReconciliation.FileSchemaInfo(anchor, null, null)),
            Map.of(),
            // A truncated listing publishes its columns without their per-file values; rebinding restores
            // conforming paths while non-conforming paths read null and must warn.
            overThePrefix.withoutPerFileEvidence(),
            List.of(),
            ExternalSchema.EMPTY
        );
        FileSplitProvider provider = rangeAwareProvider(
            createMockRangeReader(List.of(new SplitRange(0, 2000))),
            null,
            Settings.EMPTY,
            createMultiFileStorageRegistry(payloads, null, everyFile)
        );

        MockLog.assertThatLogger(
            () -> provider.discoverSplits(handed),
            FileSplitProvider.class,
            new MockLog.SeenEventExpectation(
                "the missing column and file are named",
                FileSplitProvider.class.getCanonicalName(),
                Level.WARN,
                "*have no*hour*key in their path*loose/part-b.parquet*partition_sample_size*"
            )
        );
    }

    /**
     * A cap the discovered listing exceeds must answer the same way whether or not the listing was cacheable. The
     * cache reports a loader failure as a checked {@code ExecutionException}, which carries no status: handed on it
     * answers 500, where the cap's own {@link IllegalArgumentException} names the setting to raise and answers 400.
     * Asserted over both rails, because the whole point is that they agree.
     */
    public void testACapExceededAnswersTheSameWayCachedOrNot() throws Exception {
        for (boolean cached : List.of(true, false)) {
            Map<String, byte[]> payloads = new HashMap<>();
            List<StorageEntry> everyFile = twoParquetFiles(payloads);
            ExternalSourceCacheService cache = cached ? new ExternalSourceCacheService(Settings.EMPTY) : null;
            try {
                FileSplitProvider provider = rangeAwareProvider(
                    createMockRangeReader(List.of(new SplitRange(0, 2000))),
                    null,
                    Settings.EMPTY,
                    createMultiFileStorageRegistry(payloads, null, everyFile),
                    new DatasetListingService(Settings.EMPTY, cache, () -> 1, null, null)
                );
                IllegalArgumentException e = expectThrows(
                    IllegalArgumentException.class,
                    "cached=" + cached,
                    () -> provider.discoverSplits(overAPrefixOf(everyFile))
                );
                assertThat("cached=" + cached, e.getMessage(), containsString("too many files (2, limit 1)"));
                assertThat("cached=" + cached, ExceptionsHelper.status(e), equalTo(RestStatus.BAD_REQUEST));
            } finally {
                if (cache != null) {
                    cache.close();
                }
            }
        }
    }

    /**
     * The same swap, on the rail production actually runs. {@code ComputeService} reaches split discovery only
     * through {@code collectExternalSplitsAsync}; the synchronous entry point has no production caller. So every
     * unit test of the swap until now guarded a rail that cannot regress in production, while the shipping one was
     * covered by cluster tests alone.
     */
    public void testFilesPastThePrefixAreReadAsTheDatasetOnTheAsyncRail() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        List<StorageEntry> everyFile = twoParquetFiles(payloads);
        FileSplitProvider provider = rangeAwareProvider(
            createMockRangeReader(List.of(new SplitRange(0, 2000))),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            Settings.EMPTY,
            createMultiFileStorageRegistry(payloads, null, everyFile)
        );

        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        provider.discoverSplitsAsync(overAPrefixOf(everyFile), EsExecutors.DIRECT_EXECUTOR_SERVICE, future);
        SplitDiscoveryResult result = future.actionGet(10, TimeUnit.SECONDS);

        assertEquals("the async rail reads the dataset, not the prefix it was handed", 2, result.splits().size());
    }

    /**
     * A prefix context over a two-file dataset whose schema's listing held only the first file, so split discovery has
     * to list the dataset itself.
     */
    private static SplitDiscoveryContext overAPrefixOf(List<StorageEntry> everyFile) {
        List<StorageEntry> prefix = List.of(everyFile.get(0));
        ExternalSchema anchor = new ExternalSchema(List.of(datasetColumn("v", DataType.LONG, false)));
        return new SplitDiscoveryContext(
            new SimpleSourceMetadata(anchor.attributes(), "parquet", "s3://b/*.parquet"),
            GlobExpander.truncatedFileListOf(prefix, "s3://b/*.parquet"),
            Map.of(prefix.get(0).path(), new SchemaReconciliation.FileSchemaInfo(anchor, null, null)),
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            ExternalSchema.EMPTY
        );
    }

    /** {@link #overAPrefixOf} for the folder {@code s3://b/} under a declared format, as the resolver stamps it. */
    private static SplitDiscoveryContext overAFolderPrefix(List<StorageEntry> everyFile) {
        SplitDiscoveryContext prefix = overAPrefixOf(everyFile);
        return new SplitDiscoveryContext(
            new SimpleSourceMetadata(prefix.metadata().schema(), "parquet", "s3://b/"),
            GlobExpander.truncatedFileListOf(List.of(everyFile.get(0)), "s3://b/**"),
            prefix.schemaMap(),
            Map.of(ExclusionConfig.FOLDER_FORMAT_SUFFIXES_KEY, List.of(".parquet")),
            prefix.partitionInfo(),
            prefix.filterHints(),
            prefix.querySchema()
        );
    }

    /** {@link #overAPrefixOf} carrying a row demand, which is what lets discovery list a prefix of its own. */
    private static SplitDiscoveryContext overAPrefixOfDemanding(List<StorageEntry> everyFile, int rowLimit) {
        SplitDiscoveryContext prefix = overAPrefixOf(everyFile);
        return new SplitDiscoveryContext(
            prefix.metadata(),
            prefix.fileList(),
            prefix.schemaMap(),
            prefix.config(),
            prefix.partitionInfo(),
            prefix.filterHints(),
            prefix.querySchema(),
            prefix.unifiedSchema(),
            prefix.maxRecordBytes(),
            prefix.isCancelled(),
            prefix.declaredReadSpec(),
            prefix.metadataColumnNames(),
            prefix.retainedPartitionKeys(),
            rowLimit,
            PlanningMemory.NONE
        );
    }

    /** {@link #overAPrefixOf} with a reserver attached, so what discovery charges for its own file set is visible. */
    private static SplitDiscoveryContext overAPrefixOfCharging(List<StorageEntry> everyFile, PlanningMemory memory) {
        SplitDiscoveryContext prefix = overAPrefixOf(everyFile);
        return new SplitDiscoveryContext(
            prefix.metadata(),
            prefix.fileList(),
            prefix.schemaMap(),
            prefix.config(),
            prefix.partitionInfo(),
            prefix.filterHints(),
            prefix.querySchema(),
            prefix.unifiedSchema(),
            prefix.maxRecordBytes(),
            prefix.isCancelled(),
            prefix.declaredReadSpec(),
            prefix.metadataColumnNames(),
            prefix.retainedPartitionKeys(),
            prefix.rowLimit(),
            memory
        );
    }

    private static List<StorageEntry> twoParquetFiles(Map<String, byte[]> payloads) {
        payloads.put("a.parquet", new byte[2000]);
        payloads.put("b.parquet", new byte[2000]);
        return List.of(
            new StorageEntry(StoragePath.of("s3://b/a.parquet"), 2000, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/b.parquet"), 2000, Instant.EPOCH)
        );
    }

    /**
     * When the schema came from a prefix, the whole listing moved from resolution — where the listing cache served it
     * — to split discovery. A warm second query over the same dataset must still be served that listing rather than
     * pay it again, and what it is served must be the whole dataset rather than whatever the first query happened to
     * need.
     */
    /**
     * With the first attempt bounded to one file, a demand one file covers is answered from that one listing: the
     * prefix is this query's file set and nothing goes back for more. Checked on both entry points, because the sync
     * one is only reached by tests and the async one is what production runs.
     */
    public void testADemandCoveredByThePrefixIsAnsweredFromIt() throws Exception {
        for (boolean async : new boolean[] { false, true }) {
            Map<String, byte[]> payloads = new HashMap<>();
            List<StorageEntry> everyFile = twoParquetFiles(payloads);
            AtomicInteger listings = new AtomicInteger();
            try (ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY)) {
                FileSplitProvider provider = rangeAwareProvider(
                    countingRowCountReader(new AtomicInteger(), 10),
                    null,
                    ONE_FILE_FIRST,
                    createMultiFileStorageRegistry(payloads, null, everyFile, listings),
                    new DatasetListingService(ONE_FILE_FIRST, cache, null, null, null)
                );

                SplitDiscoveryResult result = discoverOn(async, provider, overAPrefixOfDemanding(everyFile, 1));

                String path = async ? "async: " : "sync: ";
                assertEquals(path + "one file was enough, so one listing was enough", 1, listings.get());
                assertEquals(path + "and only that file is read", 1, result.splits().size());
                assertTrue(path + "the file set it answered from is a prefix", result.fileSet().isTruncated());
            }
        }
    }

    /**
     * The bound is a guess: how many rows a file holds is read from its footer, after the listing. A prefix holding
     * fewer rows than the query asked for must not become the answer - that returns fewer rows than the LIMIT and says
     * nothing about it - so the attempt is thrown away and the dataset is listed in full.
     * <p>
     * One file listed first, a demand no single file covers. Without the retry the scan reads that one file and
     * answers short. Both entry points, for the reason the test above gives.
     */
    public void testAPrefixThatCannotCoverTheDemandIsDiscarded() throws Exception {
        for (boolean async : new boolean[] { false, true }) {
            Map<String, byte[]> payloads = new HashMap<>();
            List<StorageEntry> everyFile = twoParquetFiles(payloads);
            AtomicInteger listings = new AtomicInteger();
            try (ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY)) {
                FileSplitProvider provider = rangeAwareProvider(
                    countingRowCountReader(new AtomicInteger(), 10),
                    null,
                    ONE_FILE_FIRST,
                    createMultiFileStorageRegistry(payloads, null, everyFile, listings),
                    new DatasetListingService(ONE_FILE_FIRST, cache, null, null, null)
                );

                SplitDiscoveryResult result = discoverOn(async, provider, overAPrefixOfDemanding(everyFile, Integer.MAX_VALUE));

                String path = async ? "async: " : "sync: ";
                assertEquals(path + "every file is read, not just the one the prefix held", 2, result.splits().size());
                assertFalse(path + "and the file set it answered from is the whole dataset", result.fileSet().isTruncated());
                assertEquals(path + "which took a second listing", 2, listings.get());
            }
        }
    }

    /**
     * A format whose reader is not range-aware plans whole files or probes record boundaries, and neither says how many
     * rows a unit holds, so the budget can never be satisfied: a bounded first attempt could only be a listing thrown
     * away before the real one. The reader's kind is known before anything is listed, so the bound is declined up front.
     * <p>
     * The reader stands in for any text format. It is registered under the fixture's own name and extension only so
     * the fixture's paths route to it; what the provider consults is that it is not range-aware.
     */
    public void testAFormatThatCannotCountRowsListsOnce() throws Exception {
        for (boolean async : new boolean[] { false, true }) {
            Map<String, byte[]> payloads = new HashMap<>();
            List<StorageEntry> everyFile = twoParquetFiles(payloads);
            AtomicInteger listings = new AtomicInteger();
            FormatReader uncounted = mock(FormatReader.class);
            when(uncounted.formatName()).thenReturn("parquet");
            when(uncounted.fileExtensions()).thenReturn(List.of(".parquet"));
            // The interface's own default, which a mock would otherwise replace with null.
            when(uncounted.defaultErrorPolicy()).thenCallRealMethod();
            FormatReaderRegistry formats = new FormatReaderRegistry(new DecompressionCodecRegistry());
            formats.registerLazy("parquet", (st, bf) -> uncounted, Settings.EMPTY, null);
            formats.byName("parquet");
            try (ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY)) {
                FileSplitProvider provider = new FileSplitProvider(
                    FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                    new DecompressionCodecRegistry(),
                    createMultiFileStorageRegistry(payloads, null, everyFile, listings),
                    formats,
                    ONE_FILE_FIRST,
                    null,
                    new DatasetListingService(ONE_FILE_FIRST, cache, null, null, null),
                    null,
                    null
                );

                SplitDiscoveryResult result = discoverOn(async, provider, overAPrefixOfDemanding(everyFile, 1));

                String path = async ? "async: " : "sync: ";
                assertEquals(path + "one listing - a bounded attempt could never have been kept", 1, listings.get());
                assertFalse(path + "and it was the whole dataset", result.fileSet().isTruncated());
            }
        }
    }

    /** A resolved list with no files carries no format to decide from, so deciding must not read a path it lacks. */
    public void testAnEmptyListingWithADemandReadsNoPath() {
        FileSplitProvider provider = rangeAwareProvider(countingRowCountReader(new AtomicInteger(), 10), null);

        SplitDiscoveryResult result = provider.discoverSplits(contextWithRowLimit(0, 5));

        assertTrue("nothing to read, and no path read to find that out", result.splits().isEmpty());
    }

    /**
     * The wrong-data case this whole seam exists for. Discovery hands back files the prefix never saw, and each of
     * them still needs two things the prefix could not supply: the partition values its own path carries, and a read
     * contract under the dataset's schema rather than its own. Get either wrong and the query answers with nulls, or
     * with a column read under the wrong type, and nothing downstream can tell.
     * <p>
     * Four hive folders, a prefix holding the first file only, a demand covered by three. Every file that gets read -
     * including the three the prefix never named - must carry its own year and appear in the read contracts.
     */
    public void testFilesPastThePrefixCarryTheirOwnValuesAndAContract() throws Exception {
        for (boolean async : new boolean[] { false, true }) {
            Map<String, byte[]> payloads = new HashMap<>();
            List<StorageEntry> everyFile = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                payloads.put("f" + i + ".parquet", new byte[2000]);
                everyFile.add(new StorageEntry(StoragePath.of("s3://b/year=202" + i + "/f" + i + ".parquet"), 2000, Instant.EPOCH));
            }
            Settings settings = Settings.builder().put(ExternalSourceSettings.FIRST_ATTEMPT_LISTING_FILES.getKey(), 3).build();
            ExternalSchema anchor = new ExternalSchema(List.of(datasetColumn("v", DataType.LONG, false)));
            // Handed only the first file, with a read contract for it alone and year typed from that one path.
            SplitDiscoveryContext handed = new SplitDiscoveryContext(
                new SimpleSourceMetadata(anchor.attributes(), "parquet", "s3://b/year=*/*.parquet"),
                GlobExpander.truncatedFileListOf(List.of(everyFile.get(0)), "s3://b/year=*/*.parquet"),
                Map.of(everyFile.get(0).path(), new SchemaReconciliation.FileSchemaInfo(anchor, null, null)),
                Map.of("partition_detection", "hive"),
                new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of(everyFile.get(0).path(), Map.of("year", 2020))),
                List.of(),
                anchor,
                null,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                () -> false,
                DeclaredReadSpec.NONE,
                Set.of(),
                null,
                25,
                PlanningMemory.NONE
            );
            try (ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY)) {
                FileSplitProvider provider = rangeAwareProvider(
                    countingRowCountReader(new AtomicInteger(), 10),
                    null,
                    settings,
                    createMultiFileStorageRegistry(payloads, null, everyFile, new AtomicInteger()),
                    new DatasetListingService(settings, cache, null, null, null)
                );

                SplitDiscoveryResult result = discoverOn(async, provider, handed);

                String where = async ? "async: " : "sync: ";
                assertEquals(where + "three files cover a demand of 25", 3, result.splits().size());
                for (ExternalSplit split : result.splits()) {
                    FileSplit file = (FileSplit) split;
                    String path = file.path().toString();
                    int expected = Integer.parseInt(path.substring(path.indexOf("year=") + 5, path.indexOf("/f")));
                    assertEquals(where + path + " must carry the year its own path names", expected, file.partitionValues().get("year"));
                }
                Set<StoragePath> read = new HashSet<>();
                for (ExternalSplit split : result.splits()) {
                    read.add(((FileSplit) split).path());
                }
                assertTrue(
                    where + "every file read must have a read contract, including the ones the prefix never saw",
                    result.schemaMap().keySet().containsAll(read)
                );
            }
        }
    }

    /**
     * A warm query reserves what a cold one did for the same listing. The walk reserves one allowance per entry as it
     * lists; a cache hit does no walk, so it reserves the equivalent rather than the compacted list's own size. If the
     * two disagreed, the breaker limit would depend on who ran first - a query that trips on a cold node would go
     * through on a warm one, and the resolver's top-up would be subtracting bytes nobody reserved.
     */
    public void testAWarmListingReservesWhatTheColdOneDid() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        List<StorageEntry> everyFile = twoParquetFiles(payloads);
        AtomicLong cold = new AtomicLong();
        AtomicLong warm = new AtomicLong();
        AtomicInteger listings = new AtomicInteger();
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY)) {
            DatasetListingService listingService = new DatasetListingService(Settings.EMPTY, cache, null, null, null);
            FileSplitProvider provider = rangeAwareProvider(
                countingRowCountReader(new AtomicInteger(), 10),
                null,
                Settings.EMPTY,
                createMultiFileStorageRegistry(payloads, null, everyFile, listings),
                listingService
            );

            provider.discoverSplits(overAPrefixOfCharging(everyFile, cold::addAndGet));
            provider.discoverSplits(overAPrefixOfCharging(everyFile, warm::addAndGet));

            assertEquals("the second query was served the listing from the cache", 1, listings.get());
            assertEquals("and reserved for it exactly what the first did", cold.get(), warm.get());
            assertEquals(
                "which is one listing allowance per entry plus what phase 2 will hold for the two files",
                2 * FileList.LISTING_BYTES_PER_ENTRY + phase2For(everyFile, 2),
                cold.get()
            );
        }
    }

    /**
     * A folder dataset's scan lists under the address of the pattern the folder means, the one the resolver listed. The
     * entry the scan published is found by an invalidation aimed at that address; keyed by the folder as written, it
     * sat at a different address, so a retry after an object changed under the dataset removed the resolver's entry
     * and left this one stale.
     */
    public void testAFolderDatasetsScanListingIsAddressedByItsPattern() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        List<StorageEntry> everyFile = twoParquetFiles(payloads);
        AtomicInteger listings = new AtomicInteger();
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY)) {
            DatasetListingService listingService = new DatasetListingService(Settings.EMPTY, cache, null, null, null);
            FileSplitProvider provider = rangeAwareProvider(
                countingRowCountReader(new AtomicInteger(), 10),
                null,
                Settings.EMPTY,
                createMultiFileStorageRegistry(payloads, null, everyFile, listings),
                listingService
            );
            SplitDiscoveryContext folder = overAFolderPrefix(everyFile);

            provider.discoverSplits(folder);
            assertEquals("the scan listed the folder", 1, listings.get());
            provider.discoverSplits(folder);
            assertEquals("and a repeat was served from the cache", 1, listings.get());

            cache.invalidateListingsAt(StoragePath.of("s3://b/**"), "");

            provider.discoverSplits(folder);
            assertEquals("the invalidation at the pattern's address removed the entry the scan had published", 2, listings.get());
        }
    }

    /**
     * What a retry holds, stated rather than discovered. The first attempt reserves for the prefix it listed and for
     * the structures it built over it, and none of that is released when the attempt is discarded - a Run releases at
     * close, not per attempt. So a retried query holds both attempts until its execution finishes.
     * <p>
     * Over-reserved, deliberately: the alternative is releasing mid-query, which would let a second query take the
     * bytes this one is about to need again. Bounded by the first attempt's size, which is the setting, not the
     * dataset. Pinned here so the figure is a decision rather than a surprise, and so a change to it has to be
     * deliberate.
     */
    public void testARetryHoldsBothAttempts() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        List<StorageEntry> everyFile = twoParquetFiles(payloads);
        AtomicLong reserved = new AtomicLong();
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY)) {
            FileSplitProvider provider = rangeAwareProvider(
                countingRowCountReader(new AtomicInteger(), 10),
                null,
                ONE_FILE_FIRST,
                createMultiFileStorageRegistry(payloads, null, everyFile, new AtomicInteger()),
                new DatasetListingService(ONE_FILE_FIRST, cache, null, null, null)
            );
            SplitDiscoveryContext handed = new SplitDiscoveryContext(
                overAPrefixOfDemanding(everyFile, 11).metadata(),
                overAPrefixOfDemanding(everyFile, 11).fileList(),
                overAPrefixOfDemanding(everyFile, 11).schemaMap(),
                Map.of(),
                PartitionMetadata.EMPTY,
                List.of(),
                ExternalSchema.EMPTY,
                null,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                () -> false,
                DeclaredReadSpec.NONE,
                Set.of(),
                null,
                11,
                reserved::addAndGet
            );

            SplitDiscoveryResult result = provider.discoverSplits(handed);

            assertEquals("a demand of 11 over ten-row files needs both", 2, result.splits().size());
            long firstAttempt = FileList.LISTING_BYTES_PER_ENTRY + phase2For(everyFile, 1);
            long secondAttempt = 2 * FileList.LISTING_BYTES_PER_ENTRY + phase2For(everyFile, 2);
            assertEquals(
                "the discarded one-file attempt is still held alongside the two-file one",
                firstAttempt + secondAttempt,
                reserved.get()
            );
        }
    }

    /**
     * A dataset whose error policy may drop rows declines the prefix. Under skip_row or null_field a unit's record
     * count is what will be decoded, not what will be emitted, so rows the budget counted may never arrive: a prefix
     * the budget called covered could still answer short. The policy is known before anything is listed.
     */
    public void testAnErrorPolicyThatDropsRowsDeclinesThePrefix() throws Exception {
        for (String mode : new String[] { "skip_row", "null_field" }) {
            Map<String, byte[]> payloads = new HashMap<>();
            List<StorageEntry> everyFile = twoParquetFiles(payloads);
            AtomicInteger listings = new AtomicInteger();
            try (ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY)) {
                FileSplitProvider provider = rangeAwareProvider(
                    countingRowCountReader(new AtomicInteger(), 10),
                    null,
                    ONE_FILE_FIRST,
                    createMultiFileStorageRegistry(payloads, null, everyFile, listings),
                    new DatasetListingService(ONE_FILE_FIRST, cache, null, null, null)
                );
                SplitDiscoveryContext handed = withConfig(
                    overAPrefixOfDemanding(everyFile, 1),
                    Map.of(ErrorPolicy.CONFIG_ERROR_MODE, mode, ErrorPolicy.CONFIG_MAX_ERRORS, 10)
                );

                SplitDiscoveryResult result = provider.discoverSplits(handed);

                assertEquals(mode + ": one listing, of the whole dataset", 1, listings.get());
                assertFalse(mode + ": and it is not a prefix", result.fileSet().isTruncated());
            }
        }
    }

    /**
     * A dataset whose schema listing was already the whole thing is untouched by any of this: discovery does not list,
     * does not bound, and reads what it was handed. The regression guard for every mode that lists everything -
     * union_by_name, a declared mapping, anything demanding statistics.
     */
    public void testACompleteListingIsNeitherRelistedNorBounded() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        List<StorageEntry> everyFile = twoParquetFiles(payloads);
        AtomicInteger listings = new AtomicInteger();
        FileList complete = GlobExpander.fileListOf(everyFile, "s3://b/*.parquet");
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY)) {
            FileSplitProvider provider = rangeAwareProvider(
                countingRowCountReader(new AtomicInteger(), 10),
                null,
                ONE_FILE_FIRST,
                createMultiFileStorageRegistry(payloads, null, everyFile, listings),
                new DatasetListingService(ONE_FILE_FIRST, cache, null, null, null)
            );

            SplitDiscoveryResult result = provider.discoverSplits(overAPrefixOfDemanding(everyFile, 1).withScanFileSet(complete));

            assertEquals("a complete listing is the file set: nothing is listed", 0, listings.get());
            assertSame("and it is read as handed", complete, result.fileSet());
        }
    }

    /**
     * The bounded attempt is a guess, so the arithmetic at its boundary is what decides whether an answer is short.
     * One case per row, each naming what it pins. {@code rowsPerFile} is 10 throughout, so the demand alone moves the
     * boundary.
     * <p>
     * {@code listings} is the whole assertion on the retry: 1 means the prefix was kept, 2 means it was discarded and
     * the dataset listed again. {@code files} is what the query ends up reading, and it must never be short of what the
     * demand needs while the dataset can supply it.
     */
    public void testTheRetryBoundaryArithmetic() throws Exception {
        record Edge(String what, int dataset, int bound, int demand, int listings, int files) {}
        List<Edge> edges = List.of(
            // A prefix that exactly covers the demand is kept - >= is the test, not >.
            new Edge("prefix covers exactly", 4, 2, 20, 1, 2),
            // One row short is one file short, so the dataset is listed again - but the budget still stops planning
            // once the demand is covered, so the query reads three of the four files, not all of them.
            new Edge("prefix one row short", 4, 2, 21, 2, 3),
            // Covered with room to spare stops at the first file whose rows carry it over.
            new Edge("prefix covers with room", 4, 2, 5, 1, 1),
            // A demand the whole dataset cannot meet still reads all of it, and reads it once.
            new Edge("dataset cannot cover", 4, 2, 999, 2, 4),
            // A bound above the dataset returns it whole: nothing stopped short, so there is nothing to retry even
            // when the demand is unmeetable.
            new Edge("bound above dataset, unmeetable", 3, 9, 999, 1, 3),
            // A bound EQUAL to the dataset does retry, and that is the walk's documented trade: it marks a listing
            // truncated on reaching the bound rather than buying another page to prove more keys exist, so a dataset of
            // exactly the bound is called a prefix when it is not. The answer is unaffected; it costs one listing, and
            // only a dataset whose size equals the setting exactly.
            new Edge("bound equals dataset, unmeetable", 3, 3, 999, 2, 3),
            // The smallest prefix there is, covering and not covering.
            new Edge("bound of one covers", 4, 1, 10, 1, 1),
            new Edge("bound of one short", 4, 1, 11, 2, 2),
            // A demand of one is covered by one file, which is the case the whole mechanism exists for.
            new Edge("demand of one", 90, 1, 1, 1, 1)
        );

        for (Edge edge : edges) {
            for (boolean async : new boolean[] { false, true }) {
                Map<String, byte[]> payloads = new HashMap<>();
                List<StorageEntry> everyFile = new ArrayList<>(edge.dataset());
                for (int i = 0; i < edge.dataset(); i++) {
                    payloads.put("f" + i + ".parquet", new byte[2000]);
                    everyFile.add(new StorageEntry(StoragePath.of("s3://b/f" + i + ".parquet"), 2000, Instant.EPOCH));
                }
                AtomicInteger listings = new AtomicInteger();
                Settings settings = Settings.builder()
                    .put(ExternalSourceSettings.FIRST_ATTEMPT_LISTING_FILES.getKey(), edge.bound())
                    .build();
                String where = edge.what() + (async ? " [async]" : " [sync]");
                try (ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY)) {
                    FileSplitProvider provider = rangeAwareProvider(
                        countingRowCountReader(new AtomicInteger(), 10),
                        null,
                        settings,
                        createMultiFileStorageRegistry(payloads, null, everyFile, listings),
                        new DatasetListingService(settings, cache, null, null, null)
                    );

                    SplitDiscoveryResult result = discoverOn(async, provider, overAPrefixOfDemanding(everyFile, edge.demand()));

                    assertEquals(where + ": listings", edge.listings(), listings.get());
                    assertEquals(where + ": files read", edge.files(), result.splits().size());
                    long rows = totalRows(result);
                    long available = (long) edge.dataset() * 10;
                    assertTrue(
                        where + ": answered " + rows + " rows for a demand of " + edge.demand() + " with " + available + " available",
                        rows >= Math.min(edge.demand(), available)
                    );
                }
            }
        }
    }

    /**
     * What phase 2 will hold for {@code files} of this fixture, read from the same function the charge uses. Stating
     * the arithmetic here instead would let the test and the charge drift, which is the thing the shared function
     * exists to prevent.
     */
    private static long phase2For(List<StorageEntry> everyFile, int files) {
        return Phase2Reservation.bytesForDiscovered(
            new ExternalSchema(List.of(datasetColumn("v", DataType.LONG, false))),
            Set.of(),
            GlobExpander.fileListOf(everyFile.subList(0, files), "s3://b/*.parquet"),
            files
        );
    }

    private static final Settings ONE_FILE_FIRST = Settings.builder()
        .put(ExternalSourceSettings.FIRST_ATTEMPT_LISTING_FILES.getKey(), 1)
        .build();

    /** Runs discovery on the named entry point and returns what it produced. */
    private static SplitDiscoveryResult discoverOn(boolean async, FileSplitProvider provider, SplitDiscoveryContext context)
        throws Exception {
        if (async == false) {
            return provider.discoverSplits(context);
        }
        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        provider.discoverSplitsAsync(context, EsExecutors.DIRECT_EXECUTOR_SERVICE, future);
        return future.get(30, TimeUnit.SECONDS);
    }

    /**
     * The coordinator charges phase 2 per file before discovery runs, from the list the plan carries. When that list
     * is a prefix it stands down, because discovery replaces it and the prefix's structures are never built. This is
     * the charge that replaces it: one allowance per file of the set discovery listed for itself, taken before the
     * first structure is built over that set.
     * <p>
     * Two files discovered from a one-file prefix, so a charge computed over the prefix would be a third of the right
     * answer and a missing charge would be none of it.
     */
    public void testDiscoveryChargesPhase2ForTheFileSetItDiscovered() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        List<StorageEntry> everyFile = twoParquetFiles(payloads);
        AtomicLong reserved = new AtomicLong();
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY)) {
            FileSplitProvider provider = rangeAwareProvider(
                createMockRangeReader(List.of(new SplitRange(0, 2000))),
                null,
                Settings.EMPTY,
                createMultiFileStorageRegistry(payloads, null, everyFile, new AtomicInteger()),
                new DatasetListingService(Settings.EMPTY, cache, null, null, null)
            );

            SplitDiscoveryResult result = provider.discoverSplits(overAPrefixOfCharging(everyFile, reserved::addAndGet));

            assertEquals("both files were discovered from a one-file prefix", 2, result.splits().size());
            assertEquals(
                "the walk's entries plus what phase 2 will hold for the files it discovered",
                2 * FileList.LISTING_BYTES_PER_ENTRY + phase2For(everyFile, 2),
                reserved.get()
            );
        }
    }

    /** A complete listing is the query's own file set, so discovery neither re-lists nor charges: the coordinator did. */
    public void testDiscoveryOverACompleteListingChargesNothing() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        List<StorageEntry> everyFile = twoParquetFiles(payloads);
        AtomicLong reserved = new AtomicLong();
        FileSplitProvider provider = rangeAwareProvider(
            createMockRangeReader(List.of(new SplitRange(0, 2000))),
            null,
            Settings.EMPTY,
            createMultiFileStorageRegistry(payloads, null, everyFile, new AtomicInteger()),
            null
        );

        provider.discoverSplits(
            overAPrefixOfCharging(everyFile, reserved::addAndGet).withScanFileSet(GlobExpander.fileListOf(everyFile, "s3://b/*.parquet"))
        );

        assertEquals("nothing is charged twice for a listing discovery did not perform", 0L, reserved.get());
    }

    public void testASecondQueryOverTheSameDatasetIsServedItsListingFromTheCache() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        List<StorageEntry> everyFile = twoParquetFiles(payloads);
        AtomicInteger listings = new AtomicInteger();
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY)) {
            FileSplitProvider provider = rangeAwareProvider(
                createMockRangeReader(List.of(new SplitRange(0, 2000))),
                null,
                Settings.EMPTY,
                createMultiFileStorageRegistry(payloads, null, everyFile, listings),
                new DatasetListingService(Settings.EMPTY, cache, null, null, null)
            );

            SplitDiscoveryResult cold = provider.discoverSplits(overAPrefixOf(everyFile));
            SplitDiscoveryResult warm = provider.discoverSplits(overAPrefixOf(everyFile));

            assertEquals("the second query lists nothing", 1, listings.get());
            assertEquals("and reads the whole dataset", 2, cold.splits().size());
            assertEquals(cold.splits().size(), warm.splits().size());
        }
    }

    /**
     * A file deleted after a cached listing was written must not fail the whole dataset. Discovery drops the listing
     * and lists the store once more, so the query reads the files that are still there plus any that arrived since.
     * Checked on both entry points and on both the prefix rail (which lists) and the complete-listing rail (which
     * would otherwise keep planning the stale set).
     */
    public void testDeletedFileDuringDiscoveryRelistsOnceAndReadsTheStore() throws Exception {
        for (boolean async : new boolean[] { false, true }) {
            for (boolean completeListing : new boolean[] { false, true }) {
                assertDeletedFileRelists(async, completeListing);
            }
        }
    }

    /**
     * The retry runs once. A file that is still missing after the re-list fails discovery with the condition.
     */
    public void testDeletedFileDuringDiscoveryIsReturnedAfterOneRetry() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        List<StorageEntry> listing = new ArrayList<>(twoParquetFiles(payloads));
        AtomicInteger listings = new AtomicInteger();
        AtomicBoolean missing = new AtomicBoolean();
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY)) {
            FileSplitProvider provider = rangeAwareProvider(
                readerMissing("b.parquet", missing, Condition.OBJECT_NOT_FOUND),
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                Settings.EMPTY,
                createMultiFileStorageRegistry(payloads, null, listing, listings),
                new DatasetListingService(Settings.EMPTY, cache, null, null, null)
            );
            assertEquals(2, provider.discoverSplits(overAPrefixOf(listing)).splits().size());
            missing.set(true);
            ExternalClientException e = expectThrows(ExternalClientException.class, () -> provider.discoverSplits(overAPrefixOf(listing)));
            assertEquals(Condition.OBJECT_NOT_FOUND, e.condition());
            assertEquals("listed to populate the cache, then once more on the retry", 2, listings.get());
        }
    }

    /** Only a missing or rewritten object is retried. A refusal is the query's answer. */
    public void testAccessDeniedDuringDiscoveryIsNotRetried() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        List<StorageEntry> listing = new ArrayList<>(twoParquetFiles(payloads));
        AtomicInteger listings = new AtomicInteger();
        AtomicBoolean denied = new AtomicBoolean();
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY)) {
            FileSplitProvider provider = rangeAwareProvider(
                readerMissing("b.parquet", denied, Condition.ACCESS_DENIED),
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                Settings.EMPTY,
                createMultiFileStorageRegistry(payloads, null, listing, listings),
                new DatasetListingService(Settings.EMPTY, cache, null, null, null)
            );
            assertEquals(2, provider.discoverSplits(overAPrefixOf(listing)).splits().size());
            denied.set(true);
            ExternalClientException e = expectThrows(ExternalClientException.class, () -> provider.discoverSplits(overAPrefixOf(listing)));
            assertEquals(Condition.ACCESS_DENIED, e.condition());
            assertEquals("a refusal must not drop the listing", 1, listings.get());
        }
    }

    private void assertDeletedFileRelists(boolean async, boolean completeListing) throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        payloads.put("a.parquet", new byte[2000]);
        payloads.put("b.parquet", new byte[2000]);
        List<StorageEntry> listing = new ArrayList<>(
            List.of(
                new StorageEntry(StoragePath.of("s3://b/a.parquet"), 2000, Instant.EPOCH),
                new StorageEntry(StoragePath.of("s3://b/b.parquet"), 2000, Instant.EPOCH)
            )
        );
        AtomicInteger listings = new AtomicInteger();
        AtomicBoolean missing = new AtomicBoolean();
        String label = (async ? "async" : "sync") + (completeListing ? ", complete listing" : ", prefix listing");
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY)) {
            FileSplitProvider provider = rangeAwareProvider(
                readerMissing("b.parquet", missing, Condition.OBJECT_NOT_FOUND),
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                Settings.EMPTY,
                createMultiFileStorageRegistry(payloads, null, listing, listings),
                new DatasetListingService(Settings.EMPTY, cache, null, null, null)
            );
            List<StorageEntry> original = List.copyOf(listing);
            SplitDiscoveryContext warm = completeListing
                ? overAPrefixOf(original).withScanFileSet(GlobExpander.fileListOf(original, "s3://b/*.parquet"))
                : overAPrefixOf(original);
            assertEquals(label, 2, discoverOn(async, provider, warm).splits().size());

            missing.set(true);
            payloads.put("c.parquet", new byte[2000]);
            listing.clear();
            listing.add(new StorageEntry(StoragePath.of("s3://b/a.parquet"), 2000, Instant.EPOCH));
            listing.add(new StorageEntry(StoragePath.of("s3://b/c.parquet"), 2000, Instant.EPOCH));

            SplitDiscoveryContext afterDelete = completeListing
                ? overAPrefixOf(original).withScanFileSet(GlobExpander.fileListOf(original, "s3://b/*.parquet"))
                : overAPrefixOf(listing);
            SplitDiscoveryResult result = discoverOn(async, provider, afterDelete);
            Set<String> names = new HashSet<>();
            for (ExternalSplit split : result.splits()) {
                names.add(((FileSplit) split).path().objectName());
            }
            assertEquals(label + ": surviving file plus the one added after the delete", Set.of("a.parquet", "c.parquet"), names);
            assertThat(
                label + ": the stale listing was dropped, so the store was listed again",
                listings.get(),
                greaterThan(completeListing ? 0 : 1)
            );
        }
    }

    private static RangeAwareFormatReader readerMissing(String objectName, AtomicBoolean missing, Condition condition) {
        return new RangeAwareFormatReader() {
            @Override
            public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
                return Configured.empty(this);
            }

            @Override
            public List<SplitRange> cachedSplitRanges(StorageObject object) {
                return null;
            }

            @Override
            public List<SplitRange> discoverSplitRanges(StorageObject object) {
                if (missing.get() && objectName.equals(object.path().objectName())) {
                    throw new ExternalClientException(condition, object.path(), "", "");
                }
                return List.of(new SplitRange(0, 2000));
            }

            @Override
            public CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) {
                throw new UnsupportedOperationException("not called during split discovery");
            }

            @Override
            public SourceMetadata metadata(StorageObject object) {
                return null;
            }

            @Override
            public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
                return null;
            }

            @Override
            public String formatName() {
                return "parquet";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".parquet", ".parq");
            }

            @Override
            public RowPositionStrategy rowPositionStrategy() {
                return PassThroughRowPositionStrategy.INSTANCE;
            }

            @Override
            public void close() {}
        };
    }

    /**
     * The listing caps are dynamic cluster settings, so the value that counts is the one in force when the query lists,
     * not the one the node started with. A cap lowered below the dataset's size between two queries must refuse the
     * second.
     */
    public void testTheListingCapInForceWhenTheQueryListsIsTheOneThatApplies() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        List<StorageEntry> everyFile = twoParquetFiles(payloads);
        AtomicInteger maxDiscoveredFiles = new AtomicInteger(10);
        FileSplitProvider provider = rangeAwareProvider(
            createMockRangeReader(List.of(new SplitRange(0, 2000))),
            null,
            Settings.EMPTY,
            createMultiFileStorageRegistry(payloads, null, everyFile),
            new DatasetListingService(Settings.EMPTY, null, maxDiscoveredFiles::get, null, null)
        );

        assertEquals(2, provider.discoverSplits(overAPrefixOf(everyFile)).splits().size());

        maxDiscoveredFiles.set(1);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> provider.discoverSplits(overAPrefixOf(everyFile)));
        assertThat(e.getMessage(), containsString("too many files (2, limit 1)"));
    }

    /**
     * Resolution asks whether any listed file's own name implies a format the dataset does not read, and under a
     * bounded listing it can only ask that of the prefix. A file past it is the one that would reach the reader and
     * be parsed as the dataset's format anyway — wrong data rather than an error — so the question is asked again
     * over the listing the scan discovers.
     * <p>
     * The dataset reads csv, so the {@code .csv} object the prefix holds is fine and the extension the registry does
     * not claim would be too; the {@code .parquet} object past the prefix is not, and nothing before this change
     * looked at it.
     */
    public void testAConflictingFormatPastTheSchemasListingIsRefused() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        payloads.put("a.csv", new byte[2000]);
        payloads.put("b.parquet", new byte[2000]);
        List<StorageEntry> everyFile = List.of(
            new StorageEntry(StoragePath.of("s3://b/a.csv"), 2000, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/b.parquet"), 2000, Instant.EPOCH)
        );
        List<StorageEntry> prefix = List.of(everyFile.get(0));

        ExternalSchema anchor = new ExternalSchema(List.of(datasetColumn("v", DataType.LONG, false)));
        SplitDiscoveryContext handed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(anchor.attributes(), "csv", "s3://b/**"),
            GlobExpander.truncatedFileListOf(prefix, "s3://b/**"),
            Map.of(prefix.get(0).path(), new SchemaReconciliation.FileSchemaInfo(anchor, null, null)),
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            ExternalSchema.EMPTY
        );
        FileSplitProvider provider = rangeAwareProvider(
            createMockRangeReader(List.of(new SplitRange(0, 2000))),
            null,
            Settings.EMPTY,
            createMultiFileStorageRegistry(payloads, null, everyFile)
        );

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> provider.discoverSplits(handed));
        // The object name only, never the bucket or full path: see FormatNameResolver.listedFormatConflictMessage.
        assertThat(e.getMessage(), containsString("[b.parquet]"));
        assertThat(e.getMessage(), not(containsString("s3://b/b.parquet")));
        assertThat(e.getMessage(), containsString("differs from the dataset format [csv]"));
    }

    /**
     * The warning describes the dataset, not the query, so a second query over the same dataset through the same node
     * must not write it again - otherwise a dashboard refreshing every few seconds buries the one line that matters.
     * A different dataset with the same problem is still reported.
     */
    public void testADatasetsPartitionWarningIsWrittenOncePerWindowNotPerQuery() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        List<StorageEntry> everyFile = new ArrayList<>();
        for (String folder : List.of("00", "unknown")) {
            String objectName = "part-" + folder + ".parquet";
            payloads.put(objectName, new byte[2000]);
            everyFile.add(new StorageEntry(StoragePath.of("s3://b/hour=" + folder + "/" + objectName), 2000, Instant.EPOCH));
        }
        List<StorageEntry> prefix = List.of(everyFile.get(0));
        PartitionMetadata overThePrefix = HivePartitionDetector.INSTANCE.detect(prefix, w -> {});
        ExternalSchema anchor = new ExternalSchema(List.of(datasetColumn("v", DataType.LONG, false)));
        Function<String, SplitDiscoveryContext> over = location -> new SplitDiscoveryContext(
            new SimpleSourceMetadata(anchor.attributes(), "parquet", location),
            GlobExpander.truncatedFileListOf(prefix, location),
            Map.of(prefix.get(0).path(), new SchemaReconciliation.FileSchemaInfo(anchor, null, null)),
            Map.of(),
            overThePrefix,
            List.of(),
            ExternalSchema.EMPTY
        );
        FileSplitProvider provider = rangeAwareProvider(
            createMockRangeReader(List.of(new SplitRange(0, 2000))),
            null,
            Settings.EMPTY,
            createMultiFileStorageRegistry(payloads, null, everyFile),
            null,
            new NodeWarningThrottle()
        );

        MockLog.assertThatLogger(
            () -> provider.discoverSplits(over.apply("s3://b/" + "**/*.parquet")),
            FileSplitProvider.class,
            new MockLog.SeenEventExpectation(
                "the first query reports it",
                FileSplitProvider.class.getCanonicalName(),
                Level.WARN,
                "*do not fit the type the sample produced*"
            )
        );
        MockLog.assertThatLogger(
            () -> provider.discoverSplits(over.apply("s3://b/" + "**/*.parquet")),
            FileSplitProvider.class,
            new MockLog.UnseenEventExpectation(
                "the second does not repeat it",
                FileSplitProvider.class.getCanonicalName(),
                Level.WARN,
                "*do not fit the type the sample produced*"
            )
        );
        MockLog.assertThatLogger(
            () -> provider.discoverSplits(over.apply("s3://b/hour=*/*.parquet")),
            FileSplitProvider.class,
            new MockLog.SeenEventExpectation(
                "another dataset with the same problem is its own report",
                FileSplitProvider.class.getCanonicalName(),
                Level.WARN,
                "*do not fit the type the sample produced*"
            )
        );
    }

    /**
     * The query's author has to be told, not just the operator. A partition value the sampled type cannot hold
     * reads null in the rows that come back, and on main the same query returned the value - so the answer
     * changed. A node-log line throttled to once an hour cannot carry that: whoever ran the query never sees it,
     * and the nulls look like data.
     */
    public void testAValueThatDoesNotFitIsReportedToTheQueryNotJustTheLog() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        List<StorageEntry> everyFile = new ArrayList<>();
        for (String folder : List.of("00", "unknown")) {
            String objectName = "part-" + folder + ".parquet";
            payloads.put(objectName, new byte[2000]);
            everyFile.add(new StorageEntry(StoragePath.of("s3://b/hour=" + folder + "/" + objectName), 2000, Instant.EPOCH));
        }
        List<StorageEntry> prefix = List.of(everyFile.get(0));
        PartitionMetadata overThePrefix = HivePartitionDetector.INSTANCE.detect(prefix, w -> {});
        ExternalSchema anchorSchema = new ExternalSchema(List.of(datasetColumn("v", DataType.LONG, false)));
        SplitDiscoveryContext handed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(anchorSchema.attributes(), "parquet", "s3://b/" + "**/*.parquet"),
            GlobExpander.truncatedFileListOf(prefix, "s3://b/" + "**/*.parquet"),
            Map.of(prefix.get(0).path(), new SchemaReconciliation.FileSchemaInfo(anchorSchema, null, null)),
            Map.of(),
            overThePrefix,
            List.of(),
            ExternalSchema.EMPTY
        );
        FileSplitProvider provider = rangeAwareProvider(
            createMockRangeReader(List.of(new SplitRange(0, 2000))),
            null,
            Settings.EMPTY,
            createMultiFileStorageRegistry(payloads, null, everyFile)
        );

        SplitDiscoveryResult result = provider.discoverSplits(handed);

        assertThat("the result carries it, so the response can raise it", result.warnings(), hasSize(1));
        assertThat(result.warnings().get(0), containsString("hour=unknown"));
        assertThat(result.warnings().get(0), containsString("partition_sample_size"));
    }

    /**
     * The control for the two above: sampling a dataset's paths is not itself a fault. A listing bounded to one
     * folder, with eleven more past it whose values all fit the type that folder produced, reads every value
     * correctly and says nothing. A warning here would fire on every bounded partitioned query.
     */
    public void testSamplingPartitionPathsAloneWarnsAboutNothing() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        List<StorageEntry> everyFile = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            String objectName = "part-" + i + ".parquet";
            payloads.put(objectName, new byte[2000]);
            everyFile.add(new StorageEntry(StoragePath.of("s3://b/hour=" + i + "/" + objectName), 2000, Instant.EPOCH));
        }
        List<StorageEntry> prefix = List.of(everyFile.get(0));
        ExternalSchema anchor = new ExternalSchema(List.of(datasetColumn("v", DataType.LONG, false)));
        SplitDiscoveryContext handed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(anchor.attributes(), "parquet", "s3://b/" + "**/*.parquet"),
            GlobExpander.truncatedFileListOf(prefix, "s3://b/" + "**/*.parquet"),
            Map.of(prefix.get(0).path(), new SchemaReconciliation.FileSchemaInfo(anchor, null, null)),
            Map.of(),
            HivePartitionDetector.INSTANCE.detect(prefix, w -> {}).withoutPerFileEvidence(),
            List.of(),
            ExternalSchema.EMPTY
        );
        FileSplitProvider provider = rangeAwareProvider(
            createMockRangeReader(List.of(new SplitRange(0, 2000))),
            null,
            Settings.EMPTY,
            createMultiFileStorageRegistry(payloads, null, everyFile)
        );

        MockLog.assertThatLogger(() -> {
            SplitDiscoveryResult result = provider.discoverSplits(handed);
            assertEquals("every folder is planned", 12, result.splits().size());
            for (ExternalSplit split : result.splits()) {
                assertNotNull("and knows its own value", ((FileSplit) split).partitionValues().get("hour"));
            }
        },
            FileSplitProvider.class,
            new MockLog.UnseenEventExpectation(
                "sampling on its own is not worth a word",
                FileSplitProvider.class.getCanonicalName(),
                Level.WARN,
                "*partition*"
            )
        );
    }

    /** And the complete case is untouched: a listing that is the whole dataset is the query's file set already. */
    public void testACompleteListingIsUsedAsTheQuerysFileSet() {
        FileSplitProvider provider = rangeAwareProvider(createMockRangeReader(List.of(new SplitRange(0, 2000))), null);

        SplitDiscoveryResult result = provider.discoverSplits(rangeAwareContext(3));

        assertEquals("three files, each contributing its one range", 3, result.filesScanned());
        assertEquals(3, result.splits().size());
    }

    /**
     * A file's units say how many records they hold, so producing splits in listing order can stop at the file that
     * covers what the query asked for. Every file past that one is one nobody opens.
     */
    public void testSplitProductionStopsOnceTheRowDemandIsCovered() throws Exception {
        AtomicInteger opened = new AtomicInteger();
        RangeAwareFormatReader reader = countingRowCountReader(opened, 10);
        FileSplitProvider provider = rangeAwareProvider(reader, EsExecutors.DIRECT_EXECUTOR_SERVICE);

        SplitDiscoveryResult result = provider.discoverSplits(contextWithRowLimit(64, 25));

        assertThat("three ten-row files cover a demand of twenty-five", opened.get(), lessThanOrEqualTo(4));
        assertThat("and the rows produced actually cover it", totalRows(result), greaterThanOrEqualTo(25L));
    }

    /**
     * What the profile tells an operator has to match what the scan did. {@code filesScanned} promises the files
     * that contributed at least one split; counting every survivor instead reports the whole skipped tail, so the
     * one number someone would check to see whether the limit stopped the scan early says it did not - on exactly
     * the queries this change exists to speed up.
     * <p>
     * It is not a private number: it reaches the query profile and the discovery telemetry histogram.
     */
    public void testFilesScannedCountsOnlyTheFilesThatProducedASplit() throws Exception {
        AtomicInteger opened = new AtomicInteger();
        FileSplitProvider provider = rangeAwareProvider(countingRowCountReader(opened, 10), EsExecutors.DIRECT_EXECUTOR_SERVICE);

        SplitDiscoveryResult result = provider.discoverSplits(contextWithRowLimit(64, 25));

        assertThat("the budget stopped well short of the dataset", opened.get(), lessThanOrEqualTo(4));
        assertEquals("and the count reported is the files that produced splits", result.splits().size(), result.filesScanned());
        assertThat("not the whole surviving set", result.filesScanned(), lessThanOrEqualTo(4));
    }

    /** No demand, so nothing to stop for: every file is planned, as it always was. */
    public void testEveryFileIsPlannedWithoutARowDemand() throws Exception {
        AtomicInteger opened = new AtomicInteger();
        FileSplitProvider provider = rangeAwareProvider(countingRowCountReader(opened, 10), EsExecutors.DIRECT_EXECUTOR_SERVICE);

        provider.discoverSplits(contextWithRowLimit(8, FormatReader.NO_LIMIT));

        assertEquals("every file is opened when nothing bounds the demand", 8, opened.get());
    }

    /**
     * A LIMIT behind a Filter cannot stop on footer row counts, but it also must not open every
     * footer. The first {@code taskConcurrency} files get a real plan; the rest are whole-file
     * splits with no object-store I/O. Runtime then ramps readers and stops on the observed limiter.
     */
    public void testFilteredLimitPlansOnlyAFirstWaveOfFooters() throws Exception {
        int files = 8;
        int taskConcurrency = 2;
        AtomicInteger opened = new AtomicInteger();
        FileSplitProvider provider = rangeAwareProvider(countingRowCountReader(opened, 10), EsExecutors.DIRECT_EXECUTOR_SERVICE);

        SplitDiscoveryResult result = provider.discoverSplits(contextWithFilteredLimit(files, taskConcurrency));

        assertEquals("only the first wave opens a footer", taskConcurrency, opened.get());
        assertEquals("the rest still produce a whole-file split so a selective filter can continue", files, result.splits().size());
    }

    /**
     * Guard: if {@code gatherSkippingCachedFooters} passed a null reader, that reader would
     * fail-open (no wave cap) and parquet would open every footer. Expected to pass with or
     * without the text-wave skip. Does not reproduce the text regression.
     */
    public void testFilteredLimitPlansOnlyAFirstWaveOfFootersAsync() throws Exception {
        int files = 8;
        int taskConcurrency = 2;
        AtomicInteger opened = new AtomicInteger();
        FileSplitProvider provider = rangeAwareProvider(countingRowCountReader(opened, 10), EsExecutors.DIRECT_EXECUTOR_SERVICE);

        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        provider.discoverSplitsAsync(contextWithFilteredLimit(files, taskConcurrency), EsExecutors.DIRECT_EXECUTOR_SERVICE, future);
        SplitDiscoveryResult result = future.actionGet(30, TimeUnit.SECONDS);

        assertEquals("only the first wave opens a footer", taskConcurrency, opened.get());
        assertEquals("the rest still produce a whole-file split so a selective filter can continue", files, result.splits().size());
    }

    /**
     * Unfiltered LIMIT stops async planning once the first file's footer covers {@code rowLimit}
     * without planning or emitting splits for trailing files.
     */
    public void testEagerPlanSplitsAsyncUnfilteredLimitStopsAtDemand() throws Exception {
        AtomicInteger opened = new AtomicInteger();
        SplitDiscoveryContext base = rangeAwareContext(12);
        SplitDiscoveryResult result = discoverAsync(
            rangeAwareProvider(countingRowCountReader(opened, 100), EsExecutors.DIRECT_EXECUTOR_SERVICE),
            contextWithLimits(base, 2, 1, false)
        );
        assertEquals("dense file 0 covers LIMIT 1; trailing files must emit no splits", 1, result.splits().size());
        assertEquals(1, opened.get());
    }

    /**
     * All-cache-hit filtered LIMIT plans only wave 1 from cached footer ranges and emits whole-file
     * splits for files at or past {@code planWave}.
     */
    public void testEagerPlanSplitsAsyncFilteredLimitWithAllCachedFootersEmitsWholeFileTail() throws Exception {
        int files = 12;
        int taskConcurrency = 2;
        AtomicInteger opened = new AtomicInteger();
        List<SplitRange> ranges = List.of(new SplitRange(0, 2000, Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L)));
        SplitDiscoveryResult result = discoverAsync(
            rangeAwareProvider(
                createMockRangeReader(ranges, opened::incrementAndGet, new AtomicInteger(), true),
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            ),
            contextWithFilteredLimit(files, taskConcurrency)
        );
        assertEquals("all-cache-hit wave 1 plus whole-file tail must emit one split per file", files, result.splits().size());
        assertEquals("all files in wave 1 must be satisfied from cachedSplitRanges", 0, opened.get());
    }

    /**
     * Guard against pre-filter row counts dropping tail files: even if {@code rowLimit} and
     * {@code filteredLimit} are both supplied, async discovery matches sync and emits the whole-file tail.
     */
    public void testEagerPlanSplitsAsyncFilteredLimitWithRowLimitStillEmitsWholeFileTail() throws Exception {
        int files = 12;
        int taskConcurrency = 2;
        AtomicInteger opened = new AtomicInteger();
        FileSplitProvider provider = rangeAwareProvider(countingRowCountReader(opened, 100), EsExecutors.DIRECT_EXECUTOR_SERVICE);
        SplitDiscoveryContext ctx = contextWithLimits(rangeAwareContext(files), taskConcurrency, 1, true);
        SplitDiscoveryResult sync = provider.discoverSplits(ctx);
        assertEquals(files, sync.splits().size());
        assertEquals(taskConcurrency, opened.getAndSet(0));
        SplitDiscoveryResult async = discoverAsync(provider, ctx);
        assertEquals(files, async.splits().size());
        assertEquals(taskConcurrency, opened.get());
    }

    private enum Discovery {
        SYNC_PARALLEL,
        SYNC_SEQUENTIAL,
        ASYNC
    }

    private static final int TAIL_FILES = 12;
    private static final int TAIL_WAVE = 2;

    /**
     * Warm filtered LIMIT: past the first wave nothing is read, but a cached footer still prunes on the
     * coordinator. Under {@code id >= 1070} only {@code data-10} (narrowed to its one hit range) and
     * {@code data-11} (all ranges hit, so one whole-file split) survive; no cached MISS file leaves a split.
     */
    public void testWarmFilteredLimitPrunesCachedTailSyncParallel() throws Exception {
        assertWarmFilteredLimitPrunesCachedTail(Discovery.SYNC_PARALLEL);
    }

    public void testWarmFilteredLimitPrunesCachedTailSyncSequential() throws Exception {
        assertWarmFilteredLimitPrunesCachedTail(Discovery.SYNC_SEQUENTIAL);
    }

    public void testWarmFilteredLimitPrunesCachedTailAsync() throws Exception {
        assertWarmFilteredLimitPrunesCachedTail(Discovery.ASYNC);
    }

    private void assertWarmFilteredLimitPrunesCachedTail(Discovery mode) throws Exception {
        AtomicInteger gets = new AtomicInteger();
        AtomicInteger cacheHits = new AtomicInteger();
        SplitDiscoveryResult result = discoverFilteredLimitTail(mode, name -> true, gets, cacheHits, 1070, () -> false);

        assertEquals(List.of("data-10.parquet@1400", "data-11.parquet@0"), splitStarts(result));
        boolean async = mode == Discovery.ASYNC;
        assertEquals("only the sync wave reads a footer", async ? 0 : TAIL_WAVE, gets.get());
        assertEquals("every file past the wave is served from the cache", async ? TAIL_FILES : TAIL_FILES - TAIL_WAVE, cacheHits.get());
    }

    /**
     * Cold files past the wave keep today's contract: one unread whole-file split each. Even files are
     * cached: past the wave they are dropped, except {@code data-10}, which keeps two of its three ranges
     * under {@code id >= 1040} and so stays one whole-file split.
     */
    public void testFilteredLimitTailLeavesUncachedFilesUnread() throws Exception {
        Discovery mode = randomFrom(Discovery.values());
        AtomicInteger gets = new AtomicInteger();
        AtomicInteger cacheHits = new AtomicInteger();
        SplitDiscoveryResult result = discoverFilteredLimitTail(
            mode,
            name -> name.matches(".*[02468]\\.parquet"),
            gets,
            cacheHits,
            1040,
            () -> false
        );

        assertEquals(
            List.of(
                "data-10.parquet@0",
                "data-11.parquet@0",
                "data-3.parquet@0",
                "data-5.parquet@0",
                "data-7.parquet@0",
                "data-9.parquet@0"
            ),
            splitStarts(result)
        );
        boolean async = mode == Discovery.ASYNC;
        assertEquals("only wave misses read a footer", async ? 1 : TAIL_WAVE, gets.get());
        assertEquals("cached even files, past the wave for sync", async ? 6 : 5, cacheHits.get());
    }

    /** A filter that overlaps every range prunes nothing, so a cached file past the wave stays one whole-file split. */
    public void testFilteredLimitKeepsUnprunedCachedTailAsWholeFiles() throws Exception {
        Discovery mode = randomFrom(Discovery.values());
        AtomicInteger gets = new AtomicInteger();
        SplitDiscoveryResult result = discoverFilteredLimitTail(mode, name -> true, gets, new AtomicInteger(), 0, () -> false);

        List<String> starts = splitStarts(result);
        assertEquals(
            "three ranges per wave file, one whole-file split per tail file",
            TAIL_WAVE * 3 + TAIL_FILES - TAIL_WAVE,
            starts.size()
        );
        assertEquals("only wave files are split by range", TAIL_WAVE, starts.stream().filter(s -> s.endsWith("@1400")).count());
        assertEquals("only the sync wave reads a footer", mode == Discovery.ASYNC ? 0 : TAIL_WAVE, gets.get());
    }

    /** A cancel raised while the tail is peeked stops before the next tail file's peek, on every path. */
    public void testFilteredLimitTailStopsOnCancellation() {
        Discovery mode = randomFrom(Discovery.values());
        AtomicBoolean cancelled = new AtomicBoolean();
        AtomicInteger cacheHits = new AtomicInteger();
        Predicate<String> cancelOnFirstTailPeek = name -> {
            if (name.matches("data-[01]\\.parquet") == false) {
                cancelled.set(true);
            }
            return true;
        };
        Exception e = expectThrows(
            Exception.class,
            () -> discoverFilteredLimitTail(mode, cancelOnFirstTailPeek, new AtomicInteger(), cacheHits, 0, cancelled::get)
        );

        assertNotNull(ExceptionsHelper.unwrap(e, TaskCancelledException.class));
        assertEquals("one tail peek, after the async wave's", mode == Discovery.ASYNC ? TAIL_WAVE + 1 : 1, cacheHits.get());
    }

    public void testAsyncFilteredLimitStartsWaveBeforeBoundedTailPeeks() throws Exception {
        int cacheFiles = FileSplitProvider.MAX_TAIL_CACHE_FILES;
        int maxRanges = FileSplitProvider.MAX_TAIL_CACHE_RANGES;
        AtomicInteger gets = new AtomicInteger();
        AtomicInteger cacheHits = new AtomicInteger();
        AtomicInteger getsBeforeFirstTailPeek = new AtomicInteger(-1);
        RangeAwareFormatReader reader = countingCachedRangeReader(name -> {
            if (name.matches("data-[01]\\.parquet")) {
                return false;
            }
            getsBeforeFirstTailPeek.compareAndSet(-1, gets.get());
            return true;
        },
            name -> Collections.nCopies(
                name.equals("data-2.parquet") ? maxRanges + 1 : 1,
                new SplitRange(0, 2000, harvestStats("id", 0, 10))
            ),
            gets,
            cacheHits
        );
        var filter = new GreaterThanOrEqual(SRC, fieldAttr("id"), intLiteral(100), null);
        var ctx = contextWithFilteredLimit(rangeAwareContext(TAIL_WAVE + cacheFiles + 1, List.of(filter)), TAIL_WAVE);
        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        ExecutorService io = Executors.newSingleThreadExecutor();
        SplitDiscoveryResult result;
        try {
            rangeAwareProvider(reader, io).discoverSplitsAsync(ctx, io, future);
            result = future.actionGet(30, TimeUnit.SECONDS);
        } finally {
            io.shutdown();
        }
        assertTrue("first-wave reads must start before the tail is peeked", getsBeforeFirstTailPeek.get() > 0);
        assertEquals(cacheFiles, cacheHits.get());
        assertThat(splitStarts(result), containsInAnyOrder("data-2.parquet@0", "data-" + (TAIL_WAVE + cacheFiles) + ".parquet@0"));
    }

    /**
     * {@link #TAIL_FILES} files under a filtered LIMIT with a wave of {@link #TAIL_WAVE} and {@code id >= minId}. File
     * {@code i} holds three ranges, at offsets 0, 700 and 1400, with ids {@code [100i, 100i + 32]},
     * {@code [100i + 33, 100i + 65]} and {@code [100i + 66, 100i + 99]}.
     */
    private static SplitDiscoveryResult discoverFilteredLimitTail(
        Discovery mode,
        Predicate<String> cached,
        AtomicInteger gets,
        AtomicInteger cacheHits,
        int minId,
        BooleanSupplier isCancelled
    ) throws Exception {
        RangeAwareFormatReader reader = countingCachedRangeReader(cached, name -> {
            long base = 100L * Integer.parseInt(name.substring("data-".length(), name.indexOf('.')));
            return List.of(
                new SplitRange(0, 700, harvestStats("id", base, base + 32)),
                new SplitRange(700, 700, harvestStats("id", base + 33, base + 65)),
                new SplitRange(1400, 600, harvestStats("id", base + 66, base + 99))
            );
        }, gets, cacheHits);
        Expression filter = new GreaterThanOrEqual(SRC, fieldAttr("id"), intLiteral(minId), null);
        SplitDiscoveryContext ctx = contextWithFilteredLimit(rangeAwareContext(TAIL_FILES, List.of(filter)), TAIL_WAVE, isCancelled);
        return switch (mode) {
            case SYNC_PARALLEL -> rangeAwareProvider(reader, EsExecutors.DIRECT_EXECUTOR_SERVICE).discoverSplits(ctx);
            case SYNC_SEQUENTIAL -> rangeAwareProvider(reader, null).discoverSplits(ctx);
            case ASYNC -> discoverAsync(rangeAwareProvider(reader, EsExecutors.DIRECT_EXECUTOR_SERVICE), ctx);
        };
    }

    /** {@code <object name>@<offset>} per split, sorted so the listing order does not matter. */
    private static List<String> splitStarts(SplitDiscoveryResult result) {
        return result.splits().stream().map(FileSplit.class::cast).map(s -> s.path().objectName() + "@" + s.offset()).sorted().toList();
    }

    private static SplitDiscoveryResult discoverAsync(FileSplitProvider provider, SplitDiscoveryContext ctx) throws Exception {
        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        provider.discoverSplitsAsync(ctx, EsExecutors.DIRECT_EXECUTOR_SERVICE, future);
        return future.actionGet(30, TimeUnit.SECONDS);
    }

    private static SplitDiscoveryContext contextWithLimits(
        SplitDiscoveryContext base,
        int taskConcurrency,
        int rowLimit,
        boolean filteredLimit
    ) {
        return new SplitDiscoveryContext(
            base.metadata(),
            base.fileList(),
            base.schemaMap(),
            base.config(),
            base.partitionInfo(),
            base.filterHints(),
            base.querySchema(),
            base.unifiedSchema(),
            base.maxRecordBytes(),
            base.isCancelled(),
            base.declaredReadSpec(),
            base.metadataColumnNames(),
            base.retainedPartitionKeys(),
            rowLimit,
            null,
            taskConcurrency,
            TransportVersion.current(),
            filteredLimit
        );
    }

    /**
     * Text has no footer, so the filtered-LIMIT plan wave must not collapse files past
     * {@code taskConcurrency} into whole-file splits. Each CSV file large enough to range-split
     * still produces record-aligned macro splits: sequential {@code executor == null},
     * {@link FileSplitProvider#discoverSplits} with a non-null executor, and
     * {@link FileSplitProvider#discoverSplitsAsync}.
     */
    public void testFilteredLimitDoesNotApplyPlanWaveToText() throws Exception {
        int files = 8;
        int taskConcurrency = 2;
        byte[] payload = delimitedPayload("a,b,c\n");
        Map<String, byte[]> payloads = new LinkedHashMap<>();
        for (int i = 0; i < files; i++) {
            payloads.put("f" + i + ".csv", payload);
        }

        List<StorageEntry> entries = new ArrayList<>();
        for (Map.Entry<String, byte[]> file : payloads.entrySet()) {
            entries.add(new StorageEntry(StoragePath.of("s3://b/" + file.getKey()), file.getValue().length, Instant.EPOCH));
        }
        SplitDiscoveryContext ctx = contextWithFilteredLimit(
            new SplitDiscoveryContext(
                null,
                GlobExpander.fileListOf(entries, "s3://b/*.csv"),
                Map.of(),
                Map.of("mode", "plain"),
                PartitionMetadata.EMPTY,
                List.of(),
                ExternalSchema.EMPTY,
                null,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                () -> false,
                DeclaredReadSpec.NONE
            ),
            taskConcurrency
        );

        assertTextDidNotApplyPlanWave(plainCsvProvider(payloads, null).discoverSplits(ctx), files);

        FileSplitProvider parallel = plainCsvProvider(payloads, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        assertTextDidNotApplyPlanWave(parallel.discoverSplits(ctx), files);
        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        parallel.discoverSplitsAsync(ctx, EsExecutors.DIRECT_EXECUTOR_SERVICE, future);
        assertTextDidNotApplyPlanWave(future.actionGet(30, TimeUnit.SECONDS), files);
    }

    private static FileSplitProvider plainCsvProvider(Map<String, byte[]> payloads, @Nullable Executor executor) {
        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy(
            "csv",
            (s, bf) -> new CsvFormatReader(bf, CsvFormatOptions.DEFAULT, "csv", List.of(".csv")),
            Settings.EMPTY,
            null
        );
        formatRegistry.registerExtension(".csv", "csv");
        formatRegistry.byName("csv");
        return new FileSplitProvider(
            CSV_MIN_SEGMENT_BYTES,
            new DecompressionCodecRegistry(),
            createMultiFileStorageRegistry(payloads, null),
            formatRegistry,
            Settings.EMPTY,
            executor
        );
    }

    private static void assertTextDidNotApplyPlanWave(SplitDiscoveryResult result, int files) {
        Map<String, List<FileSplit>> byFile = new LinkedHashMap<>();
        for (ExternalSplit split : result.splits()) {
            FileSplit fileSplit = (FileSplit) split;
            byFile.computeIfAbsent(fileSplit.path().objectName(), k -> new ArrayList<>()).add(fileSplit);
        }
        assertEquals("every listed file still produces splits", files, byFile.size());
        for (int i = 0; i < files; i++) {
            String name = "f" + i + ".csv";
            List<FileSplit> fileSplits = byFile.get(name);
            assertThat(
                "file " + name + " must range-split, not collapse to a whole-file split past the first wave",
                fileSplits.size(),
                greaterThan(1)
            );
            for (FileSplit fs : fileSplits) {
                assertEquals("true", fs.config().get(FileSplitProvider.RECORD_ALIGNED_MACRO_SPLIT_KEY));
            }
        }
    }

    /**
     * The wave helper itself: a {@link RangeAwareFormatReader} is capped at {@code taskConcurrency};
     * CSV is not. Splittable compressed text still waves because planning scans for block
     * boundaries; gzip does not. A null reader fail-opens. Resolving through
     * {@link FormatReaderRegistry#byName} then {@link FormatReader#withConfig} (the production
     * {@code resolveConfiguredReader} shape) still waves: {@code ParquetFormatReader#withSchemaMaxFields}
     * returns another {@code ParquetFormatReader}, and ORC's {@code NoConfigFormatReader} returns
     * {@code this}. Neither supports whole-file compression, so the registry cannot wrap them in
     * {@code CompressionDelegatingFormatReader}.
     */
    public void testFilteredLimitPlanWaveAppliesOnlyToRangeAwareReaders() {
        SplitDiscoveryContext ctx = contextWithFilteredLimit(8, 2);
        RangeAwareFormatReader parquet = countingRowCountReader(new AtomicInteger(), 10);
        CsvFormatReader csv = new CsvFormatReader(
            BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build()
        );
        assertEquals(2, FileSplitProvider.filteredLimitPlanWave(ctx, 8, parquet));
        assertEquals(8, FileSplitProvider.filteredLimitPlanWave(ctx, 8, csv));
        assertEquals(8, FileSplitProvider.filteredLimitPlanWave(ctx, 8, null));

        FormatReader splittable = new CompressionDelegatingFormatReader(csv, new FakeSplittableCodec(new long[] { 0L }));
        assertEquals(2, FileSplitProvider.filteredLimitPlanWave(ctx, 8, splittable));
        assertEquals(2, FileSplitProvider.filteredLimitPlanWave(ctx, 8, splittable.withConfig(Map.of())));
        FormatReader gzip = new CompressionDelegatingFormatReader(csv, new GzipDecompressionCodec());
        assertEquals(8, FileSplitProvider.filteredLimitPlanWave(ctx, 8, gzip));

        FormatReaderRegistry registry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        registry.registerLazy("parquet", (s, bf) -> parquet, Settings.EMPTY, null);
        registry.byName("parquet");
        FormatReader resolved = registry.byName("parquet").withConfig(Map.of());
        assertThat(resolved, instanceOf(RangeAwareFormatReader.class));
        assertEquals(2, FileSplitProvider.filteredLimitPlanWave(ctx, 8, resolved));
    }

    public void testFilteredLimitPlanWaveCoversPagedNonReducingUnboundedLimits() {
        RangeAwareFormatReader parquet = countingRowCountReader(new AtomicInteger(), 10);
        CsvFormatReader csv = new CsvFormatReader(
            BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build()
        );
        FormatReader splittable = new CompressionDelegatingFormatReader(csv, new FakeSplittableCodec(new long[] { 0L }));
        FormatReader gzip = new CompressionDelegatingFormatReader(csv, new GzipDecompressionCodec());

        // Paged non-reducing LIMIT without usable RowBudget (e.g. MV_EXPAND | LIMIT): waves for range-aware & splittable.
        SplitDiscoveryContext mvExpandPaged = pagedWaveContext(contextWithRowLimit(8, FormatReader.NO_LIMIT), FormatReader.NO_LIMIT);
        assertEquals(2, FileSplitProvider.filteredLimitPlanWave(mvExpandPaged, 8, parquet));
        assertEquals(2, FileSplitProvider.filteredLimitPlanWave(mvExpandPaged, 8, splittable));
        assertEquals(8, FileSplitProvider.filteredLimitPlanWave(mvExpandPaged, 8, csv));
        assertEquals(8, FileSplitProvider.filteredLimitPlanWave(mvExpandPaged, 8, gzip));
        assertEquals(8, FileSplitProvider.filteredLimitPlanWave(mvExpandPaged, 8, null));

        // Paged non-reducing LIMIT with error_mode: skip_row: RowBudget is unusable, so wave applies.
        SplitDiscoveryContext skipRowPaged = pagedWaveContext(withConfig(contextWithRowLimit(8, 10), Map.of("error_mode", "skip_row")), 10);
        assertEquals(2, FileSplitProvider.filteredLimitPlanWave(skipRowPaged, 8, parquet));

        // Paged fail-fast LIMIT 10: RowBudget is usable, so no wave cap (budget stops once demand is covered).
        SplitDiscoveryContext failFastLimitPaged = pagedWaveContext(contextWithRowLimit(8, 10), 10);
        assertEquals(8, FileSplitProvider.filteredLimitPlanWave(failFastLimitPaged, 8, parquet));

        // Paged reducing scan (STATS / SORT): never waves.
        assertEquals(8, FileSplitProvider.filteredLimitPlanWave(mvExpandPaged.withReducingScan(true), 8, parquet));

        // Non-paged eager without filteredLimit: never waves (even with skip_row or NO_LIMIT).
        assertEquals(8, FileSplitProvider.filteredLimitPlanWave(skipRowPaged.withPagedListing(false), 8, parquet));
    }

    private static SplitDiscoveryContext pagedWaveContext(SplitDiscoveryContext base, int rowLimit) {
        return new SplitDiscoveryContext(
            base.metadata(),
            base.fileList(),
            base.schemaMap(),
            base.config(),
            base.partitionInfo(),
            base.filterHints(),
            base.querySchema(),
            base.unifiedSchema(),
            base.maxRecordBytes(),
            base.isCancelled(),
            base.declaredReadSpec(),
            base.metadataColumnNames(),
            base.retainedPartitionKeys(),
            rowLimit,
            null,
            2,
            TransportVersion.current(),
            false
        ).withPagedListing(true);
    }

    /**
     * Splittable compressed text still pays {@code findBlockBoundaries} per planned file, so the
     * filtered-LIMIT wave keeps that scan to {@code taskConcurrency}. Files past the wave become
     * whole-file splits with no object-store I/O. Sequential, parallel, and async all cap the scan.
     */
    public void testFilteredLimitPlansOnlyAFirstWaveOfBlockBoundaryScans() throws Exception {
        assumeTrue("bzip2 wrap is snapshot-only", Build.current().isSnapshot());
        int files = 8;
        int taskConcurrency = 2;
        long fileLength = 1_000_000_000L;
        long[] boundaries = new long[200];
        for (int i = 0; i < boundaries.length; i++) {
            boundaries[i] = (long) i * 5_000_000L;
        }
        FakeSplittableCodec codec = new FakeSplittableCodec(boundaries);
        List<StorageEntry> entries = new ArrayList<>();
        for (int i = 0; i < files; i++) {
            entries.add(new StorageEntry(StoragePath.of("s3://b/f" + i + ".ndjson.bz2"), fileLength, Instant.EPOCH));
        }
        SplitDiscoveryContext ctx = contextWithFilteredLimit(
            new SplitDiscoveryContext(
                null,
                GlobExpander.fileListOf(entries, "s3://b/*.ndjson.bz2"),
                Map.of(),
                PartitionMetadata.EMPTY,
                List.of()
            ),
            taskConcurrency
        );

        codec.resetScans();
        assertBlockBoundaryWave(splittableBz2Provider(codec, null).discoverSplits(ctx), files, taskConcurrency);
        assertEquals("sequential plans only the first wave", taskConcurrency, codec.scans());

        FileSplitProvider parallel = splittableBz2Provider(codec, EsExecutors.DIRECT_EXECUTOR_SERVICE);
        codec.resetScans();
        assertBlockBoundaryWave(parallel.discoverSplits(ctx), files, taskConcurrency);
        assertEquals("parallel plans only the first wave", taskConcurrency, codec.scans());

        codec.resetScans();
        PlainActionFuture<SplitDiscoveryResult> future = new PlainActionFuture<>();
        parallel.discoverSplitsAsync(ctx, EsExecutors.DIRECT_EXECUTOR_SERVICE, future);
        assertBlockBoundaryWave(future.actionGet(30, TimeUnit.SECONDS), files, taskConcurrency);
        assertEquals("async plans only the first wave", taskConcurrency, codec.scans());
    }

    private static FileSplitProvider splittableBz2Provider(FakeSplittableCodec codec, @Nullable Executor executor) {
        DecompressionCodecRegistry codecRegistry = new DecompressionCodecRegistry();
        codecRegistry.register(codec);
        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(codecRegistry);
        formatRegistry.registerLazy("ndjson", (s, bf) -> new NdJsonFormatReader(s, bf, null), Settings.EMPTY, null);
        formatRegistry.registerExtension(".ndjson", "ndjson");
        formatRegistry.byName("ndjson");
        return new FileSplitProvider(
            FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
            codecRegistry,
            createMockStorageRegistry(),
            formatRegistry,
            Settings.EMPTY,
            executor
        );
    }

    private static void assertBlockBoundaryWave(SplitDiscoveryResult result, int files, int taskConcurrency) {
        Map<String, List<FileSplit>> byFile = new LinkedHashMap<>();
        for (ExternalSplit split : result.splits()) {
            FileSplit fileSplit = (FileSplit) split;
            byFile.computeIfAbsent(fileSplit.path().objectName(), k -> new ArrayList<>()).add(fileSplit);
        }
        assertEquals("every listed file still produces splits", files, byFile.size());
        for (int i = 0; i < files; i++) {
            String name = "f" + i + ".ndjson.bz2";
            List<FileSplit> fileSplits = byFile.get(name);
            if (i < taskConcurrency) {
                assertThat("wave file " + name + " must keep block-aligned splits", fileSplits.size(), greaterThan(1));
            } else {
                assertEquals("file " + name + " past the wave collapses to a whole-file split", 1, fileSplits.size());
            }
        }
    }

    /**
     * A unit that cannot say how many records it holds makes the running total a floor rather than a count, so the
     * budget gives up and every file is planned. The reader here reports ranges without statistics, which is what
     * every format that is not row-group or stripe based does.
     */
    public void testADemandIsIgnoredWhenUnitsCannotReportTheirRecordCount() throws Exception {
        AtomicInteger opened = new AtomicInteger();
        RangeAwareFormatReader reader = countingRowCountReader(opened, -1);
        FileSplitProvider provider = rangeAwareProvider(reader, EsExecutors.DIRECT_EXECUTOR_SERVICE);

        provider.discoverSplits(contextWithRowLimit(8, 5));

        assertEquals("a demand nobody can count against plans everything", 8, opened.get());
    }

    /**
     * The same guard, where it can actually be observed. With every unit uncountable the test above cannot tell the
     * guard from its absence: the running total never advances either way, so everything is planned either way.
     * One uncountable file among countable ones separates them - give up and all eight are planned; ignore the
     * uncountable one and the countable files cover the demand after four.
     * <p>
     * Giving up is the only safe answer: an uncountable unit makes the total a floor rather than a count, and
     * stopping on a floor plans too few splits, which returns fewer rows than the query asked for.
     */
    public void testOneUncountableUnitAmongCountableOnesStillAbandonsTheDemand() throws Exception {
        AtomicInteger opened = new AtomicInteger();
        // data-1 reports ranges with no statistics; every other file reports ten rows. It has to sit before
        // the demand would be covered, or the walk stops short of it and the guard is never reached.
        RangeAwareFormatReader reader = mixedRowCountReader(opened, 10, "data-1.parquet");
        FileSplitProvider provider = rangeAwareProvider(reader, EsExecutors.DIRECT_EXECUTOR_SERVICE);

        provider.discoverSplits(contextWithRowLimit(8, 25));

        assertEquals("one unit that cannot be counted abandons the budget for the whole scan", 8, opened.get());
    }

    /**
     * A reader whose units carry row counts except for one named file, which reports ranges with no statistics -
     * what every format that is not row-group or stripe based does.
     */
    private static RangeAwareFormatReader mixedRowCountReader(AtomicInteger opened, long rowsPerUnit, String uncountable) {
        List<SplitRange> counted = List.of(new SplitRange(0, 2000, Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, rowsPerUnit)));
        List<SplitRange> uncounted = List.of(new SplitRange(0, 2000));
        return new RangeAwareFormatReader() {
            @Override
            public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
                return Configured.empty(this);
            }

            @Override
            public List<SplitRange> cachedSplitRanges(StorageObject object) {
                return null;
            }

            @Override
            public List<SplitRange> discoverSplitRanges(StorageObject object) {
                opened.incrementAndGet();
                return uncountable.equals(object.path().objectName()) ? uncounted : counted;
            }

            @Override
            public CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) {
                throw new UnsupportedOperationException("not called during split discovery");
            }

            @Override
            public SourceMetadata metadata(StorageObject object) {
                return null;
            }

            @Override
            public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
                return null;
            }

            @Override
            public String formatName() {
                return "parquet";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".parquet");
            }

            @Override
            public RowPositionStrategy rowPositionStrategy() {
                return PassThroughRowPositionStrategy.INSTANCE;
            }

            @Override
            public void close() {}
        };
    }

    /**
     * Under a row-dropping error policy a unit's record count is what will be decoded, not what will be emitted, so
     * counting towards the demand would plan too few files and return fewer rows than were asked for.
     */
    public void testADemandIsIgnoredWhenTheErrorPolicyDropsRows() throws Exception {
        AtomicInteger opened = new AtomicInteger();
        FileSplitProvider provider = rangeAwareProvider(countingRowCountReader(opened, 10), EsExecutors.DIRECT_EXECUTOR_SERVICE);

        SplitDiscoveryContext base = contextWithRowLimit(8, 5);
        Map<String, Object> config = new HashMap<>(base.config());
        config.put("error_mode", "skip_row");
        provider.discoverSplits(withConfig(base, config));

        assertEquals("a policy that drops rows plans everything", 8, opened.get());
    }

    /**
     * A range reader that counts the files it opens and reports {@code rowsPerUnit} records for each range it
     * emits, or no statistics at all when that is negative — the shape of a format that cannot count records.
     */
    private static RangeAwareFormatReader countingRowCountReader(AtomicInteger opened, long rowsPerUnit) {
        List<SplitRange> ranges = rowsPerUnit < 0
            ? List.of(new SplitRange(0, 2000))
            : List.of(new SplitRange(0, 2000, Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, rowsPerUnit)));
        AtomicInteger discoverCalls = new AtomicInteger();
        return createMockRangeReader(ranges, opened::incrementAndGet, discoverCalls);
    }

    /** {@code fileCount} single-range files, and the row demand a query carried down to split discovery. */
    private static SplitDiscoveryContext contextWithRowLimit(int fileCount, int rowLimit) {
        SplitDiscoveryContext base = rangeAwareContext(fileCount);
        return new SplitDiscoveryContext(
            base.metadata(),
            base.fileList(),
            base.schemaMap(),
            base.config(),
            base.partitionInfo(),
            base.filterHints(),
            base.querySchema(),
            base.unifiedSchema(),
            base.maxRecordBytes(),
            base.isCancelled(),
            base.declaredReadSpec(),
            base.metadataColumnNames(),
            base.retainedPartitionKeys(),
            rowLimit,
            null
        );
    }

    private static SplitDiscoveryContext contextWithFilteredLimit(int fileCount, int taskConcurrency) {
        return contextWithFilteredLimit(rangeAwareContext(fileCount), taskConcurrency);
    }

    private static SplitDiscoveryContext contextWithFilteredLimit(SplitDiscoveryContext base, int taskConcurrency) {
        return contextWithFilteredLimit(base, taskConcurrency, base.isCancelled());
    }

    private static SplitDiscoveryContext contextWithFilteredLimit(
        SplitDiscoveryContext base,
        int taskConcurrency,
        BooleanSupplier isCancelled
    ) {
        return new SplitDiscoveryContext(
            base.metadata(),
            base.fileList(),
            base.schemaMap(),
            base.config(),
            base.partitionInfo(),
            base.filterHints(),
            base.querySchema(),
            base.unifiedSchema(),
            base.maxRecordBytes(),
            isCancelled,
            base.declaredReadSpec(),
            base.metadataColumnNames(),
            base.retainedPartitionKeys(),
            FormatReader.NO_LIMIT,
            null,
            taskConcurrency,
            TransportVersion.current(),
            true
        );
    }

    private static SplitDiscoveryContext withConfig(SplitDiscoveryContext base, Map<String, Object> config) {
        return new SplitDiscoveryContext(
            base.metadata(),
            base.fileList(),
            base.schemaMap(),
            config,
            base.partitionInfo(),
            base.filterHints(),
            base.querySchema(),
            base.unifiedSchema(),
            base.maxRecordBytes(),
            base.isCancelled(),
            base.declaredReadSpec(),
            base.metadataColumnNames(),
            base.retainedPartitionKeys(),
            base.rowLimit(),
            null
        );
    }

    private static long totalRows(SplitDiscoveryResult result) {
        long rows = 0;
        for (ExternalSplit split : result.splits()) {
            var stats = split.splitStats();
            if (stats != null && stats.rowCount() >= 0) {
                rows += stats.rowCount();
            }
        }
        return rows;
    }

    private static FileSplitProvider rangeAwareProvider(RangeAwareFormatReader reader, @Nullable Executor executor) {
        return rangeAwareProvider(reader, executor, Settings.EMPTY);
    }

    private static FileSplitProvider rangeAwareProvider(RangeAwareFormatReader reader, @Nullable Executor executor, Settings settings) {
        return rangeAwareProvider(reader, executor, settings, false);
    }

    private static FileSplitProvider rangeAwareProvider(
        RangeAwareFormatReader reader,
        @Nullable Executor executor,
        Settings settings,
        boolean releasesExecutor
    ) {
        return rangeAwareProvider(reader, executor, settings, createMockStorageRegistry(releasesExecutor, releasesExecutor, settings));
    }

    private static FileSplitProvider rangeAwareProvider(
        RangeAwareFormatReader reader,
        @Nullable Executor executor,
        Settings settings,
        StorageProviderRegistry storageRegistry
    ) {
        return rangeAwareProvider(reader, executor, settings, storageRegistry, null);
    }

    private static FileSplitProvider rangeAwareProvider(
        RangeAwareFormatReader reader,
        @Nullable Executor executor,
        Settings settings,
        StorageProviderRegistry storageRegistry,
        @Nullable DatasetListingService listingService
    ) {
        return rangeAwareProvider(reader, executor, settings, storageRegistry, listingService, null);
    }

    private static FileSplitProvider rangeAwareProvider(
        RangeAwareFormatReader reader,
        @Nullable Executor executor,
        Settings settings,
        StorageProviderRegistry storageRegistry,
        @Nullable DatasetListingService listingService,
        @Nullable NodeWarningThrottle warnings
    ) {
        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formatRegistry.registerLazy("parquet", (s, bf) -> reader, Settings.EMPTY, null);
        formatRegistry.byName("parquet");
        return new FileSplitProvider(
            FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
            new DecompressionCodecRegistry(),
            storageRegistry,
            formatRegistry,
            settings,
            executor,
            listingService,
            warnings,
            null
        );
    }

    private static SplitDiscoveryContext rangeAwareContext(int fileCount) {
        return rangeAwareContext(fileCount, List.of());
    }

    private static SplitDiscoveryContext rangeAwareContext(int fileCount, List<Expression> filterHints) {
        List<StorageEntry> entries = new ArrayList<>(fileCount);
        for (int i = 0; i < fileCount; i++) {
            entries.add(new StorageEntry(StoragePath.of("s3://b/data-" + i + ".parquet"), 2000, Instant.EPOCH));
        }
        FileList fileList = GlobExpander.fileListOf(entries, "s3://b/*.parquet");
        return new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, filterHints);
    }

    /**
     * Range reader that serves {@code rangesByName} from {@code cachedSplitRanges} for names matching
     * {@code cachedObjectName} and counts one {@code readBytesAsync} (or sync footer read) per miss.
     * Completes the GET inline so a few thousand files stay cheap.
     */
    private static RangeAwareFormatReader countingCachedRangeReader(
        Predicate<String> cachedObjectName,
        Function<String, List<SplitRange>> rangesByName,
        AtomicInteger gets,
        AtomicInteger cacheHits
    ) {
        DirectBufferFactory factory = DirectBufferFactory.forBreaker(NoopCircuitBreaker.INSTANCE);
        return new RangeAwareFormatReader() {
            @Override
            public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
                return Configured.empty(this);
            }

            @Override
            public List<SplitRange> discoverSplitRanges(StorageObject object) {
                gets.incrementAndGet();
                return rangesByName.apply(object.path().objectName());
            }

            @Override
            public List<SplitRange> cachedSplitRanges(StorageObject object) {
                if (cachedObjectName.test(object.path().objectName()) == false) {
                    return null;
                }
                cacheHits.incrementAndGet();
                return rangesByName.apply(object.path().objectName());
            }

            @Override
            public List<SplitRange> peekSplitRanges(StorageObject object, int maxRanges) {
                List<SplitRange> ranges = cachedSplitRanges(object);
                return ranges != null && ranges.size() <= maxRanges ? ranges : null;
            }

            @Override
            public void discoverSplitRangesAsync(StorageObject object, Executor executor, ActionListener<List<SplitRange>> listener) {
                long len;
                try {
                    len = Math.min(8, object.length());
                } catch (IOException e) {
                    listener.onFailure(e);
                    return;
                }
                object.readBytesAsync(0, len, factory, executor, ActionListener.wrap(buf -> {
                    gets.incrementAndGet();
                    buf.close();
                    listener.onResponse(rangesByName.apply(object.path().objectName()));
                }, listener::onFailure));
            }

            @Override
            public CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) {
                throw new UnsupportedOperationException("not called during split discovery");
            }

            @Override
            public SourceMetadata metadata(StorageObject object) {
                return null;
            }

            @Override
            public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
                return null;
            }

            @Override
            public String formatName() {
                return "parquet";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".parquet", ".parq");
            }

            @Override
            public RowPositionStrategy rowPositionStrategy() {
                return PassThroughRowPositionStrategy.INSTANCE;
            }

            @Override
            public void close() {}
        };
    }

    /**
     * Range reader whose async path issues {@code readBytesAsync} then waits on {@code release}, so tests
     * can prove the caller returned and that GETs overlapped.
     */
    private static RangeAwareFormatReader delayedAsyncRangeReader(
        CountDownLatch started,
        CountDownLatch release,
        CopyOnWriteArrayList<String> getPools,
        @Nullable AtomicInteger inFlight,
        @Nullable AtomicInteger peak
    ) {
        return delayedAsyncRangeReader(started, release, getPools, inFlight, peak, null, null);
    }

    /**
     * As {@link #delayedAsyncRangeReader(CountDownLatch, CountDownLatch, CopyOnWriteArrayList, AtomicInteger, AtomicInteger)}
     * plus {@link RangeAwareFormatReader#cachedSplitRanges} for names matching {@code cachedObjectName}.
     */
    private static RangeAwareFormatReader delayedAsyncRangeReader(
        CountDownLatch started,
        CountDownLatch release,
        CopyOnWriteArrayList<String> getPools,
        @Nullable AtomicInteger inFlight,
        @Nullable AtomicInteger peak,
        @Nullable Predicate<String> cachedObjectName,
        @Nullable AtomicInteger cacheHits
    ) {
        DirectBufferFactory factory = DirectBufferFactory.forBreaker(NoopCircuitBreaker.INSTANCE);
        return new RangeAwareFormatReader() {
            @Override
            public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
                return Configured.empty(this);
            }

            @Override
            public List<SplitRange> discoverSplitRanges(StorageObject object) throws IOException {
                return List.of(new SplitRange(0, object.length()));
            }

            @Override
            public List<SplitRange> cachedSplitRanges(StorageObject object) {
                String name = object.path().objectName();
                if (cachedObjectName == null || cachedObjectName.test(name) == false) {
                    return null;
                }
                if (cacheHits != null) {
                    cacheHits.incrementAndGet();
                }
                try {
                    return List.of(new SplitRange(0, object.length()));
                } catch (IOException e) {
                    return null;
                }
            }

            @Override
            public void discoverSplitRangesAsync(StorageObject object, Executor executor, ActionListener<List<SplitRange>> listener) {
                final long len;
                try {
                    len = Math.min(8, object.length());
                } catch (IOException e) {
                    listener.onFailure(e);
                    return;
                }
                object.readBytesAsync(0, len, factory, executor, ActionListener.wrap(buf -> {
                    try {
                        getPools.add(EsExecutors.executorName(Thread.currentThread()));
                        if (inFlight != null && peak != null) {
                            peak.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
                        }
                        started.countDown();
                        if (release.await(30, TimeUnit.SECONDS) == false) {
                            listener.onFailure(new IllegalStateException("timed out waiting to release split-range GET"));
                            return;
                        }
                        listener.onResponse(List.of(new SplitRange(0, object.length())));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        listener.onFailure(e);
                    } catch (IOException e) {
                        listener.onFailure(e);
                    } finally {
                        if (inFlight != null) {
                            inFlight.decrementAndGet();
                        }
                        buf.close();
                    }
                }, listener::onFailure));
            }

            @Override
            public CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) {
                throw new UnsupportedOperationException("not called during split discovery");
            }

            @Override
            public SourceMetadata metadata(StorageObject object) {
                return null;
            }

            @Override
            public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
                return null;
            }

            @Override
            public String formatName() {
                return "parquet";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".parquet", ".parq");
            }

            @Override
            public RowPositionStrategy rowPositionStrategy() {
                return PassThroughRowPositionStrategy.INSTANCE;
            }

            @Override
            public void close() {}
        };
    }

    private static RangeAwareFormatReader createMockRangeReader(List<SplitRange> ranges) {
        return createMockRangeReader(ranges, () -> {}, new AtomicInteger());
    }

    private static RangeAwareFormatReader createMockRangeReader(List<SplitRange> ranges, Runnable onDiscover) {
        return createMockRangeReader(ranges, onDiscover, new AtomicInteger());
    }

    private static RangeAwareFormatReader createMockRangeReader(List<SplitRange> ranges, AtomicInteger discoverCalls) {
        return createMockRangeReader(ranges, () -> {}, discoverCalls);
    }

    private static RangeAwareFormatReader createCachedRangeReader(List<SplitRange> ranges) {
        return createMockRangeReader(ranges, () -> {}, new AtomicInteger(), true);
    }

    private static RangeAwareFormatReader createMockRangeReader(List<SplitRange> ranges, Runnable onDiscover, AtomicInteger discoverCalls) {
        return createMockRangeReader(ranges, onDiscover, discoverCalls, false);
    }

    private static RangeAwareFormatReader createMockRangeReader(
        List<SplitRange> ranges,
        Runnable onDiscover,
        AtomicInteger discoverCalls,
        boolean serveCachedRanges
    ) {
        return createMockRangeReader(ranges, onDiscover, discoverCalls, serveCachedRanges, null);
    }

    private static RangeAwareFormatReader createMockRangeReader(
        List<SplitRange> ranges,
        Runnable onDiscover,
        AtomicInteger discoverCalls,
        boolean serveCachedRanges,
        @Nullable BiPredicate<DataType, DataType> extraDeclaredCoercions
    ) {
        return new RangeAwareFormatReader() {

            @Override
            public boolean supportsDeclaredCoercion(DataType from, DataType to) {
                return (extraDeclaredCoercions != null && extraDeclaredCoercions.test(from, to))
                    || RangeAwareFormatReader.super.supportsDeclaredCoercion(from, to);
            }

            @Override
            public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
                return Configured.empty(this);
            }

            @Override
            public List<SplitRange> cachedSplitRanges(StorageObject object) {
                return serveCachedRanges ? ranges : null;
            }

            @Override
            public List<SplitRange> discoverSplitRanges(StorageObject object) {
                onDiscover.run();
                discoverCalls.incrementAndGet();
                return ranges;
            }

            @Override
            public CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) {
                throw new UnsupportedOperationException("not called during split discovery");
            }

            @Override
            public SourceMetadata metadata(StorageObject object) {
                return null;
            }

            @Override
            public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
                return null;
            }

            @Override
            public String formatName() {
                return "parquet";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".parquet", ".parq");
            }

            @Override
            public RowPositionStrategy rowPositionStrategy() {
                return PassThroughRowPositionStrategy.INSTANCE;
            }

            @Override
            public void close() {}
        };
    }

    private static StorageProviderRegistry createMockStorageRegistry() {
        return createMockStorageRegistry(false, false, Settings.EMPTY);
    }

    private static StorageProviderRegistry createMockStorageRegistry(boolean nativeAsync, boolean releasesExecutor, Settings settings) {
        StorageProviderRegistry registry = new StorageProviderRegistry(settings);
        StorageProvider mockProvider = new StorageProvider() {
            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) {
                return null; // directory-aware listing is irrelevant to this test double
            }

            @Override
            public StorageObject newObject(StoragePath path) {
                return newObject(path, 0);
            }

            @Override
            public StorageObject newObject(StoragePath path, long length) {
                return newObject(path, length, Instant.EPOCH);
            }

            @Override
            public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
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
                        return new ByteArrayInputStream(new byte[0]);
                    }

                    @Override
                    public InputStream newStream(long position, long len) {
                        return new ByteArrayInputStream(new byte[0]);
                    }

                    @Override
                    public long length() {
                        return length;
                    }

                    @Override
                    public Instant lastModified() {
                        return lastModified;
                    }

                    @Override
                    public boolean exists() {
                        return true;
                    }

                    @Override
                    public StoragePath path() {
                        return path;
                    }

                    @Override
                    public boolean supportsNativeAsync() {
                        return nativeAsync;
                    }

                    @Override
                    public boolean readBytesAsyncReleasesExecutor() {
                        return releasesExecutor;
                    }
                };
            }

            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
                return new StorageIterator() {
                    @Override
                    public boolean hasNext() {
                        return false;
                    }

                    @Override
                    public StorageEntry next() {
                        throw new java.util.NoSuchElementException();
                    }

                    @Override
                    public void close() {}
                };
            }

            @Override
            public boolean exists(StoragePath path) {
                return true;
            }

            @Override
            public List<String> supportedSchemes() {
                return List.of("s3", "gs", "file");
            }

            @Override
            public void close() {}
        };
        for (String scheme : List.of("s3", "gs", "file")) {
            registry.registerFactory(scheme, StorageProviderFactory.noConfigKeys(() -> mockProvider));
        }
        return registry;
    }

    /** S3 mock that serves {@code payload} for range reads (newline boundary scanning during split discovery). */
    private static StorageProviderRegistry createPayloadStorageRegistry(byte[] payload) {
        StorageProviderRegistry registry = new StorageProviderRegistry(Settings.EMPTY);
        StorageProvider payloadProvider = new StorageProvider() {
            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) {
                return null; // directory-aware listing is irrelevant to this test double
            }

            @Override
            public StorageObject newObject(StoragePath path) {
                return newObject(path, payload.length);
            }

            @Override
            public StorageObject newObject(StoragePath path, long length) {
                return newObject(path, length, Instant.EPOCH);
            }

            @Override
            public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
                assertEquals(payload.length, length);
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
                        return new ByteArrayInputStream(payload);
                    }

                    @Override
                    public InputStream newStream(long position, long len) {
                        int p = Math.toIntExact(position);
                        int l = Math.toIntExact(len);
                        return new ByteArrayInputStream(payload, p, l);
                    }

                    @Override
                    public long length() {
                        return payload.length;
                    }

                    @Override
                    public Instant lastModified() {
                        return lastModified;
                    }

                    @Override
                    public boolean exists() {
                        return true;
                    }

                    @Override
                    public StoragePath path() {
                        return path;
                    }
                };
            }

            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
                return new StorageIterator() {
                    @Override
                    public boolean hasNext() {
                        return false;
                    }

                    @Override
                    public StorageEntry next() {
                        throw new java.util.NoSuchElementException();
                    }

                    @Override
                    public void close() {}
                };
            }

            @Override
            public boolean exists(StoragePath path) {
                return true;
            }

            @Override
            public List<String> supportedSchemes() {
                return List.of("s3");
            }

            @Override
            public void close() {}
        };
        registry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> payloadProvider));
        return registry;
    }

    // -- UNION_BY_NAME file retention --

    /**
     * A file whose schema is disjoint from the query projection still contributes all-NULL rows
     * (the null group under {@code STATS BY}, {@code IS NULL} matches, {@code SORT}/{@code LIMIT}
     * positions). Keep it; the per-file mapping is a count-only / null-fill read, not a drop.
     */
    public void testKeepsFileWithNoProjColumnOverlap() {
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        StoragePath pathB = StoragePath.of("s3://b/b.parquet");
        StoragePath pathC = StoragePath.of("s3://b/c.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(
                new StorageEntry(pathA, 100, Instant.EPOCH),
                new StorageEntry(pathB, 200, Instant.EPOCH),
                new StorageEntry(pathC, 300, Instant.EPOCH)
            ),
            "s3://b/*.parquet"
        );

        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(
            pathA,
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"), refAttr("name"))), null, null)
        );
        schemaInfo.put(
            pathB,
            new SchemaReconciliation.FileSchemaInfo(
                new ExternalSchema(List.of(refAttr("id"), refAttr("name"), refAttr("bonus"))),
                null,
                null
            )
        );
        schemaInfo.put(pathC, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("bonus"))), null, null));
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            new ExternalSchema(List.of(refAttr("id"), refAttr("name")))
        );
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals(3, splits.size());
        assertEquals(pathA, ((FileSplit) splits.get(0)).path());
        assertEquals(pathB, ((FileSplit) splits.get(1)).path());
        assertEquals(pathC, ((FileSplit) splits.get(2)).path());
    }

    public void testKeepsFileWithPartialOverlap() {
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        StoragePath pathB = StoragePath.of("s3://b/b.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(pathA, 100, Instant.EPOCH), new StorageEntry(pathB, 200, Instant.EPOCH)),
            "s3://b/*.parquet"
        );

        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(
            pathA,
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"), refAttr("name"))), null, null)
        );
        schemaInfo.put(
            pathB,
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("bonus"), refAttr("name"))), null, null)
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            new ExternalSchema(List.of(refAttr("id"), refAttr("name")))
        );
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals(2, splits.size());
        assertEquals(pathA, ((FileSplit) splits.get(0)).path());
        assertEquals(pathB, ((FileSplit) splits.get(1)).path());
    }

    public void testKeepsAllFilesWhenProjectedSetEmpty() {
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        StoragePath pathB = StoragePath.of("s3://b/b.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(pathA, 100, Instant.EPOCH), new StorageEntry(pathB, 200, Instant.EPOCH)),
            "s3://b/*.parquet"
        );

        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(pathA, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, null));
        schemaInfo.put(pathB, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("bonus"))), null, null));
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            ExternalSchema.EMPTY
        );
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals("All files retained when projected set is empty (e.g. COUNT(*))", 2, splits.size());
    }

    public void testKeepsAllFilesWhenNoSchemaInfo() {
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        StoragePath pathB = StoragePath.of("s3://b/b.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(pathA, 100, Instant.EPOCH), new StorageEntry(pathB, 200, Instant.EPOCH)),
            "s3://b/*.parquet"
        );

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            new ExternalSchema(List.of(refAttr("id"), refAttr("name")))
        );
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals("All files retained when no schema info (FIRST_FILE_WINS)", 2, splits.size());
    }

    public void testKeepsFileWhenProjectionIsOnlyPartitionColumns() {
        StoragePath pathA = StoragePath.of("s3://b/year=2024/a.parquet");
        StoragePath pathB = StoragePath.of("s3://b/year=2024/b.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(pathA, 100, Instant.EPOCH), new StorageEntry(pathB, 200, Instant.EPOCH)),
            "s3://b/year=*/*.parquet"
        );

        PartitionMetadata partitions = new PartitionMetadata(
            Map.of("year", DataType.INTEGER),
            Map.of(pathA, Map.of("year", 2024), pathB, Map.of("year", 2024))
        );

        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(pathA, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, null));
        schemaInfo.put(pathB, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("bonus"))), null, null));
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            partitions,
            List.of(),
            new ExternalSchema(List.of(refAttr("year")))
        );
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals("All files retained when projection is only partition columns", 2, splits.size());
    }

    public void testKeepsFileWhenSchemaInfoEntryMissing() {
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        StoragePath pathB = StoragePath.of("s3://b/b.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(pathA, 100, Instant.EPOCH), new StorageEntry(pathB, 200, Instant.EPOCH)),
            "s3://b/*.parquet"
        );

        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(
            pathA,
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"), refAttr("name"))), null, null)
        );
        // pathB intentionally has no entry in schemaInfo
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            new ExternalSchema(List.of(refAttr("id"), refAttr("name")))
        );
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals("File without schema info entry is kept (conservative)", 2, splits.size());
    }

    public void testPartitionPruneKeepsDisjointSchemaFile() {
        StoragePath pathA = StoragePath.of("s3://b/year=2024/a.parquet");
        StoragePath pathB = StoragePath.of("s3://b/year=2024/b.parquet");
        StoragePath pathC = StoragePath.of("s3://b/year=2023/c.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(
                new StorageEntry(pathA, 100, Instant.EPOCH),
                new StorageEntry(pathB, 200, Instant.EPOCH),
                new StorageEntry(pathC, 300, Instant.EPOCH)
            ),
            "s3://b/year=*/*.parquet"
        );

        PartitionMetadata partitions = new PartitionMetadata(
            Map.of("year", DataType.INTEGER),
            Map.of(pathA, Map.of("year", 2024), pathB, Map.of("year", 2024), pathC, Map.of("year", 2023))
        );

        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(
            pathA,
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"), refAttr("name"))), null, null)
        );
        schemaInfo.put(pathB, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("bonus"))), null, null));
        schemaInfo.put(
            pathC,
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"), refAttr("name"))), null, null)
        );
        Expression yearFilter = new Equals(SRC, fieldAttr("year"), intLiteral(2024));
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            partitions,
            List.of(yearFilter),
            new ExternalSchema(List.of(refAttr("id"), refAttr("name")))
        );
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        // pathC pruned by partition filter (year=2023). pathB has no overlap with [id, name] but is
        // kept: all-NULL rows still contribute.
        assertEquals(2, splits.size());
        assertEquals(pathA, ((FileSplit) splits.get(0)).path());
        assertEquals(pathB, ((FileSplit) splits.get(1)).path());
    }

    // -- filter-based file skipping --

    public void testSkipIfFilterOnMissingColumn_comparison() {
        Expression filter = new GreaterThan(SRC, fieldAttr("price"), intLiteral(100), null);
        assertTrue(
            "File missing 'price' column should be skipped for price > 100",
            FileSplitProvider.skipIfFilterOnMissingColumns(List.of(filter), Set.of("name", "id"))
        );
    }

    public void testSkipIfFilterOnMissingColumn_isNull() {
        Expression filter = new IsNull(SRC, fieldAttr("price"));
        assertFalse(
            "IS NULL on missing column evaluates to TRUE — file should NOT be skipped",
            FileSplitProvider.skipIfFilterOnMissingColumns(List.of(filter), Set.of("name", "id"))
        );
    }

    public void testSkipIfFilterOnMissingColumn_isNotNull() {
        Expression filter = new IsNotNull(SRC, fieldAttr("price"));
        assertTrue(
            "IS NOT NULL on missing column evaluates to FALSE — file should be skipped",
            FileSplitProvider.skipIfFilterOnMissingColumns(List.of(filter), Set.of("name", "id"))
        );
    }

    public void testSkipIfFilterOnMissingColumn_columnPresent() {
        Expression filter = new Equals(SRC, fieldAttr("price"), intLiteral(100));
        assertFalse(
            "Column exists in file — should NOT be skipped",
            FileSplitProvider.skipIfFilterOnMissingColumns(List.of(filter), Set.of("price", "name"))
        );
    }

    public void testSkipIfFilterOnMissingColumn_noSchemaInfoIntegration() {
        // When no schema info is available, discoverSplits does not call skipIfFilterOnMissingColumns
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(pathA, 100, Instant.EPOCH)), "s3://b/*.parquet");

        Expression filter = new GreaterThan(SRC, fieldAttr("price"), intLiteral(100), null);
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of(filter));
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals("File without schema info should NOT be skipped (conservative)", 1, splits.size());
    }

    public void testSkipIfFilterOnMissingColumn_literalOnlyConjunct() {
        Expression filter = new Literal(SRC, true, DataType.BOOLEAN);
        assertFalse(
            "Unrecognized expression should be conservative — should NOT skip",
            FileSplitProvider.skipIfFilterOnMissingColumns(List.of(filter), Set.of("name"))
        );
    }

    public void testSkipIfFilterOnMissingColumn_literalOpColumn() {
        // Literal on the left: 100 < price (equivalent to price > 100)
        Expression filter = new GreaterThan(SRC, intLiteral(100), fieldAttr("price"), null);
        assertTrue(
            "Literal-op-column form with missing column should also skip",
            FileSplitProvider.skipIfFilterOnMissingColumns(List.of(filter), Set.of("name"))
        );
    }

    public void testSkipIfFilterOnMissingColumn_equalsMissing() {
        Expression filter = new Equals(SRC, fieldAttr("status"), intLiteral(1));
        assertTrue("Equals on missing column should skip", FileSplitProvider.skipIfFilterOnMissingColumns(List.of(filter), Set.of("name")));
    }

    public void testSkipIfFilterOnMissingColumn_partitionColumnNotTreatedAsMissing() {
        // Partition column 'year' is not in fileSchema but is in partitionValues
        StoragePath pathA = StoragePath.of("s3://b/year=2024/a.parquet");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(pathA, 100, Instant.EPOCH)), "s3://b/year=*/*.parquet");

        PartitionMetadata partitions = new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of(pathA, Map.of("year", 2024)));

        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(
            pathA,
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"), refAttr("name"))), null, null)
        );
        Expression yearFilter = new Equals(SRC, fieldAttr("year"), intLiteral(2024));
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            partitions,
            List.of(yearFilter),
            new ExternalSchema(List.of(refAttr("id")))
        );
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals("Partition column should not be treated as missing — file should NOT be skipped", 1, splits.size());
    }

    public void testStandardMetadataColumnNotTreatedAsMissing() {
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(pathA, 100, Instant.EPOCH)), "s3://b/*.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(pathA, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, null));
        Expression indexFilter = new Equals(SRC, metadataAttr("_index"), new Literal(SRC, new BytesRef("ds"), DataType.KEYWORD));
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(indexFilter),
            new ExternalSchema(List.of(refAttr("id"))),
            ExternalMetadataColumns.metadataNames(indexFilter.references())
        );
        assertEquals("_index is engine-materialised, not missing from the file", 1, provider.discoverSplits(ctx).splits().size());
    }

    public void testIndexIsNullConstantSoIsNotNullSkipsFile() {
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(pathA, 100, Instant.EPOCH)), "s3://b/*.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(pathA, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, null));
        Expression indexFilter = new IsNotNull(SRC, metadataAttr(ExternalMetadataColumns.INDEX));
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(indexFilter),
            new ExternalSchema(List.of(refAttr("id"))),
            ExternalMetadataColumns.metadataNames(indexFilter.references())
        );
        assertEquals(
            "_index is a null per-file constant, so IS NOT NULL eliminates the file",
            0,
            provider.discoverSplits(ctx).splits().size()
        );
    }

    public void testIndexEqualityDoesNotCertifyASkip() {
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(pathA, 100, Instant.EPOCH)), "s3://b/*.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(pathA, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, null));
        Expression indexFilter = new Equals(
            SRC,
            metadataAttr(ExternalMetadataColumns.INDEX),
            new Literal(SRC, new BytesRef("other"), DataType.KEYWORD)
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(indexFilter),
            new ExternalSchema(List.of(refAttr("id"))),
            ExternalMetadataColumns.metadataNames(indexFilter.references())
        );
        assertEquals(
            "_index is a null per-file constant, so equality is UNKNOWN and cannot certify a skip",
            1,
            provider.discoverSplits(ctx).splits().size()
        );
    }

    public void testPhysicalIndexEqualsDatasetNameSkipsFileWithoutColumn() {
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(pathA, 100, Instant.EPOCH)), "s3://b/*.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(pathA, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, null));
        Expression indexFilter = new Equals(SRC, fieldAttr("_index"), new Literal(SRC, new BytesRef("ds"), DataType.KEYWORD));
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(indexFilter),
            new ExternalSchema(List.of(refAttr("id"))),
            new ExternalSchema(List.of(refAttr("id"), refAttr("_index"))),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE
        );
        assertEquals("a missing data column is null, not the dataset name", 0, provider.discoverSplits(ctx).splits().size());
    }

    public void testMetadataBindingDoesNotDependOnFileSchema() {
        StoragePath path = StoragePath.of("s3://b/a.parquet");
        FileList files = GlobExpander.fileListOf(List.of(new StorageEntry(path, 100, Instant.EPOCH)), path.toString());
        Attribute index = metadataAttr("_index");
        ExternalSchema fileSchema = new ExternalSchema(List.of(refAttr("id"), refAttr("_index")));
        // The file physically carries an _index column in the knownSchema arm and not in the other. Either way
        // the binding is the relation-wide one — the engine's null constant — so IS NOT NULL certifies the skip
        // in both, and the file's own column is never consulted.
        for (boolean knownSchema : List.of(false, true)) {
            SplitDiscoveryContext context = new SplitDiscoveryContext(
                null,
                files,
                knownSchema ? Map.of(path, new SchemaReconciliation.FileSchemaInfo(fileSchema, null, null)) : Map.of(),
                Map.of(),
                PartitionMetadata.EMPTY,
                List.of(new IsNotNull(SRC, index)),
                new ExternalSchema(List.of(refAttr("id"))),
                ExternalMetadataColumns.metadataNames(List.of(index))
            );
            assertTrue(provider.discoverSplits(context).exhaustivelyPruned());
        }
    }

    public void testPhysicalIndexEqualsOtherNameSkipsFileWithoutColumn() {
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(pathA, 100, Instant.EPOCH)), "s3://b/*.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(pathA, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, null));
        Expression indexFilter = new Equals(SRC, fieldAttr("_index"), new Literal(SRC, new BytesRef("other"), DataType.KEYWORD));
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(indexFilter),
            new ExternalSchema(List.of(refAttr("id"))),
            new ExternalSchema(List.of(refAttr("id"), refAttr("_index"))),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE
        );
        assertEquals("equality to a missing data column cannot match", 0, provider.discoverSplits(ctx).splits().size());
    }

    public void testPhysicalIndexIsNotNullSkipsFileWithoutColumn() {
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(pathA, 100, Instant.EPOCH)), "s3://b/*.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(pathA, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, null));
        Expression indexFilter = new IsNotNull(SRC, fieldAttr("_index"));
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(indexFilter),
            new ExternalSchema(List.of(refAttr("id"))),
            new ExternalSchema(List.of(refAttr("id"), refAttr("_index"))),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE
        );
        assertEquals("a missing physical _index is null", 0, provider.discoverSplits(ctx).splits().size());
    }

    public void testPhysicalVersionIsNotNullSkipsFileWithoutColumn() {
        Instant mtime = Instant.ofEpochMilli(1_700_000_000_000L);
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(pathA, 100, mtime)), "s3://b/*.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(pathA, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, null));
        Expression versionFilter = new IsNotNull(SRC, fieldAttr(ExternalMetadataColumns.VERSION));
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(versionFilter),
            new ExternalSchema(List.of(refAttr("id"))),
            new ExternalSchema(List.of(refAttr("id"), refAttr(ExternalMetadataColumns.VERSION))),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE
        );
        assertEquals("a missing physical _version is null, not the file mtime", 0, provider.discoverSplits(ctx).splits().size());
    }

    public void testMixedFilesIndexFilterKeepsOnlyFileWithPhysicalIndex() {
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        StoragePath pathB = StoragePath.of("s3://b/b.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(pathA, 100, Instant.EPOCH), new StorageEntry(pathB, 200, Instant.EPOCH)),
            "s3://b/*.parquet"
        );
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(pathA, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, null));
        schemaInfo.put(
            pathB,
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"), refAttr("_index"))), null, null)
        );
        Expression indexFilter = new Equals(SRC, fieldAttr("_index"), new Literal(SRC, new BytesRef("ds"), DataType.KEYWORD));
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(indexFilter),
            new ExternalSchema(List.of(refAttr("id"))),
            new ExternalSchema(List.of(refAttr("id"), refAttr("_index"))),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE
        );
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();
        assertEquals(1, splits.size());
        assertEquals(pathB, ((FileSplit) splits.getFirst()).path());
    }

    /**
     * An unbound {@code _file.size} is an ordinary data column. Discovery must not prune by the
     * listing storage stat: both files survive a size predicate that would have dropped the small
     * one if the overlay leaked into the filter map.
     */
    public void testUnboundFileSizeFilterDoesNotUseListingStat() {
        StoragePath small = StoragePath.of("s3://b/small.parquet");
        StoragePath large = StoragePath.of("s3://b/large.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(small, 10, Instant.EPOCH), new StorageEntry(large, 1000, Instant.EPOCH)),
            "s3://b/*.parquet"
        );
        Attribute size = new ReferenceAttribute(SRC, FileMetadataColumns.SIZE, DataType.LONG);
        Expression filter = new GreaterThan(SRC, size, new Literal(SRC, 100L, DataType.LONG), null);
        ExternalSchema schema = new ExternalSchema(List.of(refAttr("id"), datasetColumn(FileMetadataColumns.SIZE, DataType.LONG, false)));
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemas = Map.of(
            small,
            new SchemaReconciliation.FileSchemaInfo(schema, null, null),
            large,
            new SchemaReconciliation.FileSchemaInfo(schema, null, null)
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemas,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(filter),
            schema,
            Set.of()
        );
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();
        assertEquals(2, splits.size());
        assertTrue(((FileSplit) splits.get(0)).partitionValues().containsKey(FileMetadataColumns.SIZE));
        assertTrue(((FileSplit) splits.get(1)).partitionValues().containsKey(FileMetadataColumns.SIZE));
    }

    public void testUnboundFileSizeMissingFromFileIsCertifiedSkip() {
        StoragePath path = StoragePath.of("s3://b/a.parquet");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(path, 100, Instant.EPOCH)), "s3://b/*.parquet");
        Attribute size = new ReferenceAttribute(SRC, FileMetadataColumns.SIZE, DataType.LONG);
        Expression filter = new GreaterThan(SRC, size, new Literal(SRC, 100L, DataType.LONG), null);
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemas = Map.of(
            path,
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, null)
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemas,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(filter),
            new ExternalSchema(List.of(refAttr("id"), datasetColumn(FileMetadataColumns.SIZE, DataType.LONG, false))),
            Set.of()
        );
        assertEquals(0, provider.discoverSplits(ctx).splits().size());
    }

    public void testBoundFileSizeFilterUsesListingStat() {
        StoragePath small = StoragePath.of("s3://b/small.parquet");
        StoragePath large = StoragePath.of("s3://b/large.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(small, 10, Instant.EPOCH), new StorageEntry(large, 1000, Instant.EPOCH)),
            "s3://b/*.parquet"
        );
        Attribute size = new ExternalMetadataAttribute(SRC, FileMetadataColumns.SIZE, DataType.LONG);
        Expression filter = new GreaterThan(SRC, size, new Literal(SRC, 100L, DataType.LONG), null);
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            Map.of(),
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(filter),
            ExternalSchema.EMPTY,
            Set.of(FileMetadataColumns.SIZE)
        );
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();
        assertEquals(1, splits.size());
        assertEquals(large, ((FileSplit) splits.get(0)).path());
    }

    public void testPhysicalPerFileMetadataNamesAreNullWhenMissingFromFile() {
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        StoragePath pathB = StoragePath.of("s3://b/b.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(pathA, 100, Instant.ofEpochMilli(1234)), new StorageEntry(pathB, 100, Instant.ofEpochMilli(5678))),
            "s3://b/*.parquet"
        );
        for (String name : ExternalMetadataColumns.PER_FILE_CONSTANT_NAMES) {
            Attribute column = new ReferenceAttribute(SRC, name, MetadataAttribute.dataType(name));
            ExternalSchema unified = new ExternalSchema(
                List.of(refAttr("id"), datasetColumn(name, MetadataAttribute.dataType(name), false))
            );
            Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemas = Map.of(
                pathA,
                new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, null),
                pathB,
                new SchemaReconciliation.FileSchemaInfo(unified, null, null)
            );
            for (boolean isNull : List.of(true, false)) {
                Expression filter = isNull ? new IsNull(SRC, column) : new IsNotNull(SRC, column);
                SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                    null,
                    fileList,
                    schemas,
                    Map.of(),
                    PartitionMetadata.EMPTY,
                    List.of(filter),
                    unified,
                    unified,
                    SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                    () -> false,
                    DeclaredReadSpec.NONE
                );
                List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();
                assertEquals(name, isNull ? 2 : 1, splits.size());
                assertEquals(name, isNull ? pathA : pathB, ((FileSplit) splits.getFirst()).path());
            }
        }
    }

    public void testRecordRefIsKeptForReaderRegardlessOfBinding() {
        StoragePath path = StoragePath.of("s3://b/a.parquet");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(path, 100, Instant.EPOCH)), path.toString());
        Attribute value = new ReferenceAttribute(SRC, "value", DataType.KEYWORD);
        ExternalSchema fileSchema = new ExternalSchema(List.of(refAttr("value")));
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemas = Map.of(
            path,
            new SchemaReconciliation.FileSchemaInfo(fileSchema, null, null)
        );
        // _file.record_ref is composed per row, so it is materializable on every file whichever way its
        // output attribute is bound. The standard names are per-file constants and are covered separately.
        String name = FileMetadataColumns.RECORD_REF;
        for (boolean metadata : List.of(false, true)) {
            Attribute column = metadata
                ? new ExternalMetadataAttribute(SRC, name, DataType.LONG)
                : new ReferenceAttribute(SRC, name, DataType.LONG);
            List<Attribute> output = List.of(value, column);
            for (Expression filter : List.of(new IsNull(SRC, column), new IsNotNull(SRC, column))) {
                SplitDiscoveryContext context = new SplitDiscoveryContext(
                    null,
                    fileList,
                    schemas,
                    Map.of(),
                    PartitionMetadata.EMPTY,
                    List.of(filter),
                    ExternalSchema.dataAttributesOf(output),
                    ExternalMetadataColumns.metadataNames(output)
                );
                assertEquals(name, 1, provider.discoverSplits(context).filesScanned());
            }
        }
    }

    public void testRecordRefNotTreatedAsMissing() {
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(pathA, 100, Instant.EPOCH)), "s3://b/*.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(pathA, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, null));
        Expression recordRefFilter = new IsNotNull(
            SRC,
            new ExternalMetadataAttribute(SRC, FileMetadataColumns.RECORD_REF, DataType.KEYWORD)
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(recordRefFilter),
            new ExternalSchema(List.of(refAttr("id"))),
            ExternalMetadataColumns.metadataNames(recordRefFilter.references())
        );
        assertEquals("_file.record_ref is composed per record, not missing from the file", 1, provider.discoverSplits(ctx).splits().size());
    }

    public void testIdIsNullConstantSoIsNotNullSkipsFile() {
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(pathA, 100, Instant.EPOCH)), "s3://b/*.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(pathA, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, null));
        Expression idFilter = new IsNotNull(SRC, metadataAttr(ExternalMetadataColumns.ID));
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(idFilter),
            new ExternalSchema(List.of(refAttr("id"))),
            ExternalMetadataColumns.metadataNames(idFilter.references())
        );
        assertEquals(
            "_id is a null per-file constant, so IS NOT NULL eliminates the file",
            0,
            provider.discoverSplits(ctx).splits().size()
        );
    }

    public void testSourceIsNullConstantSoIsNotNullSkipsFile() {
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(pathA, 100, Instant.EPOCH)), "s3://b/*.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(pathA, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, null));
        Expression sourceFilter = new IsNotNull(SRC, metadataAttr(ExternalMetadataColumns.SOURCE));
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(sourceFilter),
            new ExternalSchema(List.of(refAttr("id"))),
            ExternalMetadataColumns.metadataNames(sourceFilter.references())
        );
        assertEquals(
            "_source is a null per-file constant, so IS NOT NULL eliminates the file",
            0,
            provider.discoverSplits(ctx).splits().size()
        );
    }

    public void testIdEqualsDoesNotSkipFile() {
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(pathA, 100, Instant.EPOCH)), "s3://b/*.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(pathA, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, null));
        Expression idEquals = new Equals(
            SRC,
            metadataAttr(ExternalMetadataColumns.ID),
            new Literal(SRC, new BytesRef("row-1"), DataType.KEYWORD)
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(idEquals),
            new ExternalSchema(List.of(refAttr("id"))),
            ExternalMetadataColumns.metadataNames(idEquals.references())
        );
        assertEquals(
            "_id is a null per-file constant, so equality is UNKNOWN and cannot certify a skip",
            1,
            provider.discoverSplits(ctx).splits().size()
        );
    }

    public void testVersionEqualsKeepsEveryFileAcrossDifferentMtimes() {
        Instant mtimeA = Instant.ofEpochMilli(1_700_000_000_000L);
        Instant mtimeB = Instant.ofEpochMilli(1_800_000_000_000L);
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        StoragePath pathB = StoragePath.of("s3://b/b.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(new StorageEntry(pathA, 100, mtimeA), new StorageEntry(pathB, 100, mtimeB)),
            "s3://b/*.parquet"
        );
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        ExternalSchema schema = new ExternalSchema(List.of(refAttr("id")));
        schemaInfo.put(pathA, new SchemaReconciliation.FileSchemaInfo(schema, null, null));
        schemaInfo.put(pathB, new SchemaReconciliation.FileSchemaInfo(schema, null, null));
        Expression versionEquals = new Equals(
            SRC,
            metadataAttr(ExternalMetadataColumns.VERSION),
            new Literal(SRC, mtimeA.toEpochMilli(), DataType.LONG)
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(versionEquals),
            schema,
            ExternalMetadataColumns.metadataNames(versionEquals.references())
        );
        assertEquals(
            "_version no longer carries the file mtime, so equality to one mtime eliminates neither file",
            2,
            provider.discoverSplits(ctx).splits().size()
        );
    }

    public void testVersionEqualsKeepsFileBecauseVersionIsNull() {
        Instant mtime = Instant.ofEpochMilli(1_700_000_000_000L);
        StoragePath pathA = StoragePath.of("s3://b/a.parquet");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(pathA, 100, mtime)), "s3://b/*.parquet");
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(pathA, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, null));
        Expression versionEquals = new Equals(SRC, metadataAttr(ExternalMetadataColumns.VERSION), new Literal(SRC, 1L, DataType.LONG));
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(versionEquals),
            new ExternalSchema(List.of(refAttr("id"))),
            ExternalMetadataColumns.metadataNames(versionEquals.references())
        );
        assertEquals("_version is null, so equality is UNKNOWN and cannot certify a skip", 1, provider.discoverSplits(ctx).splits().size());
    }

    public void testSkipIfFilterOnMissingColumn_inExpression() {
        Expression filter = new In(SRC, fieldAttr("status"), List.of(intLiteral(1), intLiteral(2)));
        assertTrue("IN on missing column should skip", FileSplitProvider.skipIfFilterOnMissingColumns(List.of(filter), Set.of("name")));
    }

    public void testSkipIfFilterOnMissingColumn_multipleConjuncts() {
        Expression priceFilter = new GreaterThan(SRC, fieldAttr("price"), intLiteral(100), null);
        Expression nameFilter = new Equals(SRC, fieldAttr("name"), new Literal(SRC, new BytesRef("test"), DataType.KEYWORD));
        // price is missing, name is present — should skip because price > 100 is UNKNOWN → FALSE
        assertTrue(
            "Any conjunct on missing column should trigger skip",
            FileSplitProvider.skipIfFilterOnMissingColumns(List.of(priceFilter, nameFilter), Set.of("name", "id"))
        );
    }

    public void testSkipIfFilterOnMissingColumn_allConjunctsPresent() {
        Expression priceFilter = new GreaterThan(SRC, fieldAttr("price"), intLiteral(100), null);
        Expression nameFilter = new Equals(SRC, fieldAttr("name"), new Literal(SRC, new BytesRef("test"), DataType.KEYWORD));
        assertFalse(
            "All filter columns present — should NOT skip",
            FileSplitProvider.skipIfFilterOnMissingColumns(List.of(priceFilter, nameFilter), Set.of("price", "name"))
        );
    }

    public void testSkipIfFilterOnMissingColumn_combinedWithPartitionPruning() {
        StoragePath pathA = StoragePath.of("s3://b/year=2024/a.parquet");
        StoragePath pathB = StoragePath.of("s3://b/year=2024/b.parquet");
        StoragePath pathC = StoragePath.of("s3://b/year=2023/c.parquet");
        FileList fileList = GlobExpander.fileListOf(
            List.of(
                new StorageEntry(pathA, 100, Instant.EPOCH),
                new StorageEntry(pathB, 200, Instant.EPOCH),
                new StorageEntry(pathC, 300, Instant.EPOCH)
            ),
            "s3://b/year=*/*.parquet"
        );

        PartitionMetadata partitions = new PartitionMetadata(
            Map.of("year", DataType.INTEGER),
            Map.of(pathA, Map.of("year", 2024), pathB, Map.of("year", 2024), pathC, Map.of("year", 2023))
        );

        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = new HashMap<>();
        schemaInfo.put(
            pathA,
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"), refAttr("price"))), null, null)
        );
        schemaInfo.put(pathB, new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"))), null, null));
        schemaInfo.put(
            pathC,
            new SchemaReconciliation.FileSchemaInfo(new ExternalSchema(List.of(refAttr("id"), refAttr("price"))), null, null)
        );
        // year=2024 filter prunes pathC; price > 100 filter prunes pathB (missing 'price')
        List<Expression> filters = List.of(
            new Equals(SRC, fieldAttr("year"), intLiteral(2024)),
            new GreaterThan(SRC, fieldAttr("price"), intLiteral(100), null)
        );
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            schemaInfo,
            Map.of(),
            partitions,
            filters,
            new ExternalSchema(List.of(refAttr("id"), refAttr("price")))
        );
        List<ExternalSplit> splits = provider.discoverSplits(ctx).splits();

        assertEquals("Only pathA should survive partition + filter-column pruning", 1, splits.size());
        assertEquals(pathA, ((FileSplit) splits.get(0)).path());
    }

    public void testStorageObjectForSplit_wholeFileUsesRangeWrapper() {
        StoragePath path = StoragePath.of("file:///tmp/x.ndjson.gz");
        StorageObject delegate = mock(StorageObject.class);
        StorageProvider storage = mock(StorageProvider.class);
        when(storage.newObject(path, 42L)).thenReturn(delegate);
        FileSplit split = new FileSplit("file", path, 0, 42L, ".gz", Map.of(), Map.of());
        StorageObject got = FileSplitProvider.storageObjectForSplit(storage, split);
        assertThat(got, instanceOf(RangeStorageObject.class));
        RangeStorageObject range = (RangeStorageObject) got;
        assertEquals(0, range.offset());
        assertEquals(42L, range.length());
        verify(storage).newObject(path, 42L);
        verify(storage, never()).newObject(path);
    }

    public void testStorageObjectForSplit_firstMacroSegmentUsesRangeWrapper() {
        StoragePath path = StoragePath.of("file:///tmp/x.ndjson.bz2");
        StorageObject delegate = mock(StorageObject.class);
        StorageProvider storage = mock(StorageProvider.class);
        when(storage.newObject(path)).thenReturn(delegate);
        Map<String, Object> cfg = Map.of(FileSplitProvider.FIRST_SPLIT_KEY, "true", FileSplitProvider.COMPRESSED_OFFSET_SPLIT_KEY, "true");
        FileSplit split = new FileSplit("file", path, 0, 10L, ".bz2", cfg, Map.of());
        StorageObject got = FileSplitProvider.storageObjectForSplit(storage, split);
        assertThat(got, instanceOf(RangeStorageObject.class));
        verify(storage).newObject(path);
        verify(storage, never()).newObject(eq(path), eq(10L));
    }

    public void testStorageObjectForSplit_positiveOffsetUsesRangeWrapper() {
        StoragePath path = StoragePath.of("file:///tmp/x.ndjson");
        StorageObject delegate = mock(StorageObject.class);
        StorageProvider storage = mock(StorageProvider.class);
        when(storage.newObject(path)).thenReturn(delegate);
        FileSplit split = new FileSplit("file", path, 7, 10L, ".ndjson", Map.of(), Map.of());
        StorageObject got = FileSplitProvider.storageObjectForSplit(storage, split);
        assertThat(got, instanceOf(RangeStorageObject.class));
        verify(storage).newObject(path);
    }

    public void testStorageObjectForSplit_partitionSizeAndMtimeSeedsFullFileObject() {
        StoragePath path = StoragePath.of("file:///tmp/x.ndjson");
        StorageObject delegate = mock(StorageObject.class);
        StorageProvider storage = mock(StorageProvider.class);
        long mtime = 1_700_000_000_000L;
        Instant modified = Instant.ofEpochMilli(mtime);
        when(storage.newObject(path, 2000L, modified)).thenReturn(delegate);
        FileSplit split = new FileSplit(
            "file",
            path,
            0,
            512L,
            ".ndjson",
            Map.of(FileSplitProvider.RANGE_SPLIT_KEY, "true"),
            Map.of(FileMetadataColumns.SIZE, 2000L, FileMetadataColumns.MODIFIED, mtime)
        );
        StorageObject got = FileSplitProvider.storageObjectForSplit(storage, split);
        assertThat(got, instanceOf(RangeStorageObject.class));
        verify(storage).newObject(path, 2000L, modified);
        verify(storage, never()).newObject(path, 512L, modified);
        verify(storage, never()).newObject(eq(path), eq(512L));
        verify(storage, never()).newObject(eq(path), eq(2000L));
        verify(storage, never()).newObject(path);
    }

    public void testStorageObjectForSplit_partitionSizeIsFullFileNotSpan() {
        StoragePath path = StoragePath.of("file:///tmp/x.ndjson");
        StorageObject delegate = mock(StorageObject.class);
        StorageProvider storage = mock(StorageProvider.class);
        when(storage.newObject(path, 2000L)).thenReturn(delegate);
        FileSplit split = new FileSplit("file", path, 10, 10L, ".ndjson", Map.of(), Map.of(FileMetadataColumns.SIZE, 2000L));
        StorageObject got = FileSplitProvider.storageObjectForSplit(storage, split);
        assertThat(got, instanceOf(RangeStorageObject.class));
        RangeStorageObject range = (RangeStorageObject) got;
        assertEquals(10, range.offset());
        assertEquals(10L, range.length());
        verify(storage).newObject(path, 2000L);
        verify(storage, never()).newObject(eq(path), eq(10L));
        verify(storage, never()).newObject(path);
    }

    public void testStorageObjectForSplit_zeroListedSizeIsKnownEmpty() {
        StoragePath path = StoragePath.of("file:///tmp/empty.ndjson");
        StorageObject delegate = mock(StorageObject.class);
        StorageProvider storage = mock(StorageProvider.class);
        when(storage.newObject(path, 0L)).thenReturn(delegate);
        FileSplit split = new FileSplit("file", path, 0, 0L, ".ndjson", Map.of(), Map.of(FileMetadataColumns.SIZE, 0L));
        FileSplitProvider.storageObjectForSplit(storage, split);
        verify(storage).newObject(path, 0L);
        verify(storage, never()).newObject(path);
    }

    public void testNewObjectForFile_returnsFullFileNotRangeWrapper() {
        StoragePath path = StoragePath.of("file:///tmp/x.csv");
        StorageObject delegate = mock(StorageObject.class);
        StorageProvider storage = mock(StorageProvider.class);
        when(storage.newObject(path, 2000L)).thenReturn(delegate);
        FileSplit split = new FileSplit("file", path, 10, 10L, ".csv", Map.of(), Map.of(FileMetadataColumns.SIZE, 2000L));
        StorageObject got = FileSplitProvider.newObjectForFile(storage, split);
        assertSame(delegate, got);
        verify(storage).newObject(path, 2000L);
        verify(storage, never()).newObject(eq(path), eq(10L));
        verify(storage, never()).newObject(path);
    }

    public void testStorageObjectForSplit_fileLengthKeySeedsWithoutPartitionSize() {
        StoragePath path = StoragePath.of("file:///tmp/x.parquet");
        StorageObject delegate = mock(StorageObject.class);
        StorageProvider storage = mock(StorageProvider.class);
        when(storage.newObject(path, 2000L)).thenReturn(delegate);
        Map<String, Object> cfg = Map.of(FileSplitProvider.FILE_LENGTH_KEY, Long.toString(2000L));
        FileSplit split = new FileSplit("file", path, 0, 512L, ".parquet", cfg, Map.of());
        FileSplitProvider.storageObjectForSplit(storage, split);
        verify(storage).newObject(path, 2000L);
        verify(storage, never()).newObject(path);
        verify(storage, never()).newObject(eq(path), eq(512L));
    }

    public void testNewObjectForFile_fileLengthKeyAndMtimeUsesThreeArg() {
        StoragePath path = StoragePath.of("file:///tmp/x.parquet");
        StorageObject delegate = mock(StorageObject.class);
        StorageProvider storage = mock(StorageProvider.class);
        long mtime = 1_700_000_000_000L;
        Instant modified = Instant.ofEpochMilli(mtime);
        when(storage.newObject(path, 2000L, modified)).thenReturn(delegate);
        FileSplit split = new FileSplit(
            "file",
            path,
            0,
            512L,
            ".parquet",
            Map.of(FileSplitProvider.FILE_LENGTH_KEY, Long.toString(2000L)),
            Map.of(FileMetadataColumns.MODIFIED, mtime)
        );
        StorageObject got = FileSplitProvider.newObjectForFile(storage, split);
        assertSame(delegate, got);
        verify(storage).newObject(path, 2000L, modified);
        verify(storage, never()).newObject(eq(path), eq(2000L));
        verify(storage, never()).newObject(path);
    }

    /**
     * Multi-group grouping must place each boundary into exactly one macro-split, and groups must
     * cover all boundaries in order without gaps.
     */
    public void testGroupBoundariesProducesContiguousGroups() {
        long[] boundaries = { 0, 10, 20, 35, 55, 80, 110 };
        long fileLength = 150;
        // target = 30: first group 0..2 (span to index 3 = 35 >= 30), then 3..4 (span to idx 5 = 45 >= 30), then last 5..6
        int[][] groups = FileSplitProvider.groupBoundaries(boundaries, fileLength, 30);
        assertTrue("At least two groups expected", groups.length >= 2);

        assertEquals("First group starts at block 0", 0, groups[0][0]);
        for (int i = 1; i < groups.length; i++) {
            assertEquals("Group " + i + " must start where previous ended + 1", groups[i - 1][1] + 1, groups[i][0]);
        }
        assertEquals("Last group ends at the last block index", boundaries.length - 1, groups[groups.length - 1][1]);
    }

    /**
     * End-to-end check for the macro-split disjointness invariant: for a file with a splittable
     * codec, the generated splits must satisfy {@code split[m+1].offset == split[m].offset + split[m].length},
     * never overlap, and collectively cover the full file. Overlaps here would cause record duplication
     * at the NDJSON reader level (regression guard).
     */
    public void testBlockAlignedMacroSplitsAreDisjoint() {
        long fileLength = 1_000_000_000L;
        // Spaced ~5 MB per block for 200 blocks; macro target (32 MB) groups ~7 blocks per macro-split.
        long[] boundaries = new long[200];
        for (int i = 0; i < boundaries.length; i++) {
            boundaries[i] = (long) i * 5_000_000L;
        }

        DecompressionCodecRegistry codecRegistry = new DecompressionCodecRegistry();
        codecRegistry.register(new FakeSplittableCodec(boundaries));

        StorageProviderRegistry storageRegistry = createMockStorageRegistry();
        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(codecRegistry);

        FileSplitProvider splitter = new FileSplitProvider(
            FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
            codecRegistry,
            storageRegistry,
            formatRegistry,
            Settings.EMPTY
        );

        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/huge.ndjson.bz2"), fileLength, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.ndjson.bz2");
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();

        assertTrue("Expected multiple macro-splits", splits.size() >= 3);

        FileSplit first = (FileSplit) splits.get(0);
        assertEquals("First split starts at block 0 boundary (== 0)", 0L, first.offset());
        assertEquals("First split is marked first", "true", first.config().get(FileSplitProvider.FIRST_SPLIT_KEY));

        for (int i = 1; i < splits.size(); i++) {
            FileSplit prev = (FileSplit) splits.get(i - 1);
            FileSplit cur = (FileSplit) splits.get(i);
            assertEquals(
                "Split " + i + " must start exactly where split " + (i - 1) + " ends (disjoint, no overlap, no gap)",
                prev.offset() + prev.length(),
                cur.offset()
            );
            assertNull("Only the first split may carry the first-split marker", cur.config().get(FileSplitProvider.FIRST_SPLIT_KEY));
        }

        FileSplit last = (FileSplit) splits.get(splits.size() - 1);
        assertEquals("Last split must cover up to file length", fileLength, last.offset() + last.length());
        assertEquals("Last split is marked last", "true", last.config().get(FileSplitProvider.LAST_SPLIT_KEY));
        assertSpanSplitsStampFullFileLength(splits, StoragePath.of("s3://b/huge.ndjson.bz2"), fileLength);
    }

    /**
     * Small-file fast path: when the block boundaries fit inside a single macro-split target, the
     * splitter must emit exactly one {@link FileSplit} that covers the whole file and carries
     * both the first- and last-split markers. Exercises the {@code isLastMacroSplit && m == 0}
     * branch of {@code tryBlockAlignedSplits}.
     */
    public void testBlockAlignedSingleMacroSplit() {
        long fileLength = 1_000_000L; // well under DEFAULT_MACRO_SPLIT_TARGET (32 MB)
        long[] boundaries = { 0L, 200_000L, 500_000L, 800_000L };

        DecompressionCodecRegistry codecRegistry = new DecompressionCodecRegistry();
        codecRegistry.register(new FakeSplittableCodec(boundaries));

        StorageProviderRegistry storageRegistry = createMockStorageRegistry();
        FormatReaderRegistry formatRegistry = new FormatReaderRegistry(codecRegistry);

        FileSplitProvider splitter = new FileSplitProvider(
            FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
            codecRegistry,
            storageRegistry,
            formatRegistry,
            Settings.EMPTY
        );

        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/small.ndjson.bz2"), fileLength, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(entry), "s3://b/*.ndjson.bz2");
        SplitDiscoveryContext ctx = new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of());
        List<ExternalSplit> splits = splitter.discoverSplits(ctx).splits();

        assertEquals("Small file must produce a single macro-split", 1, splits.size());
        FileSplit only = (FileSplit) splits.get(0);
        assertEquals("Single split must start at offset 0", 0L, only.offset());
        assertEquals("Single split must cover the full file", fileLength, only.length());
        assertEquals("Single split must carry the first-split marker", "true", only.config().get(FileSplitProvider.FIRST_SPLIT_KEY));
        assertEquals("Single split must carry the last-split marker", "true", only.config().get(FileSplitProvider.LAST_SPLIT_KEY));
    }

    public void testIndexedMacroSplitsStampFullFileLength() {
        long frame = FileSplitProvider.DEFAULT_MACRO_SPLIT_TARGET;
        long fileLength = frame * 2;
        DecompressionCodecRegistry codecRegistry = new DecompressionCodecRegistry();
        codecRegistry.register(
            new FakeIndexedCodec(List.of(new FrameIndex.FrameEntry(0, frame, 1), new FrameIndex.FrameEntry(frame, frame, 1)))
        );
        FileSplitProvider splitter = new FileSplitProvider(
            FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
            codecRegistry,
            createMockStorageRegistry(),
            new FormatReaderRegistry(codecRegistry),
            Settings.EMPTY
        );
        StoragePath path = StoragePath.of("s3://b/huge.ndjson.zst");
        FileList fileList = GlobExpander.fileListOf(List.of(new StorageEntry(path, fileLength, Instant.EPOCH)), "s3://b/*.ndjson.zst");
        List<ExternalSplit> splits = splitter.discoverSplits(
            new SplitDiscoveryContext(null, fileList, Map.of(), PartitionMetadata.EMPTY, List.of())
        ).splits();
        assertSpanSplitsStampFullFileLength(splits, path, fileLength);
    }

    /** Fake SplittableDecompressionCodec returning canned block boundaries, for unit-testing split logic. */
    private static final class FakeSplittableCodec implements SplittableDecompressionCodec {
        private final long[] boundaries;
        private final AtomicInteger scans = new AtomicInteger();

        FakeSplittableCodec(long[] boundaries) {
            this.boundaries = boundaries;
        }

        int scans() {
            return scans.get();
        }

        void resetScans() {
            scans.set(0);
        }

        @Override
        public String name() {
            return "fake-bz2";
        }

        @Override
        public List<String> extensions() {
            return List.of(".bz2");
        }

        @Override
        public InputStream decompress(InputStream raw) {
            return raw;
        }

        @Override
        public long[] findBlockBoundaries(StorageObject object, long start, long end, LongConsumer ignored) {
            scans.incrementAndGet();
            return boundaries.clone();
        }

        @Override
        public InputStream decompressRange(StorageObject object, long blockStart, long nextBlockStart) {
            return new ByteArrayInputStream(new byte[0]);
        }
    }

    /** Fake IndexedDecompressionCodec returning canned frames, for unit-testing the seek-table split path. */
    private static final class FakeIndexedCodec implements IndexedDecompressionCodec {
        private final List<FrameIndex.FrameEntry> frames;

        FakeIndexedCodec(List<FrameIndex.FrameEntry> frames) {
            this.frames = frames;
        }

        @Override
        public String name() {
            return "fake-zst";
        }

        @Override
        public List<String> extensions() {
            return List.of(".zst");
        }

        @Override
        public InputStream decompress(InputStream raw) {
            return raw;
        }

        @Override
        public boolean hasIndex(StorageObject object) {
            return true;
        }

        @Override
        public FrameIndex readIndex(StorageObject object) {
            return new FrameIndex(frames);
        }

        @Override
        public InputStream decompressFrame(StorageObject object, long compressedOffset, long compressedLength) {
            return new ByteArrayInputStream(new byte[0]);
        }
    }

    public void testCancellationAbortsDiscoveryMidLoop() {
        // Five files processed sequentially (no executor). The cancellation signal flips true partway
        // through, so discovery must throw and stop polling rather than processing every file.
        StorageEntry e1 = new StorageEntry(StoragePath.of("s3://b/a.parquet"), 100, Instant.EPOCH);
        StorageEntry e2 = new StorageEntry(StoragePath.of("s3://b/b.parquet"), 100, Instant.EPOCH);
        StorageEntry e3 = new StorageEntry(StoragePath.of("s3://b/c.parquet"), 100, Instant.EPOCH);
        StorageEntry e4 = new StorageEntry(StoragePath.of("s3://b/d.parquet"), 100, Instant.EPOCH);
        StorageEntry e5 = new StorageEntry(StoragePath.of("s3://b/e.parquet"), 100, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(e1, e2, e3, e4, e5), "s3://b/*.parquet");

        // The supplier is polled once before the loop and once per file at the top of processFileForSplits.
        // It reports cancelled starting at the 4th poll, so only the first two files are processed.
        AtomicInteger polls = new AtomicInteger();
        BooleanSupplier cancel = () -> polls.incrementAndGet() > 3;

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            Map.of(),
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            ExternalSchema.EMPTY,
            null,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            cancel,
            DeclaredReadSpec.NONE
        );

        expectThrows(TaskCancelledException.class, () -> provider.discoverSplits(ctx));
        // Polling stopped as soon as cancellation was observed (4 polls), well short of the 6 it would take
        // to process all five files, proving discovery short-circuited.
        assertEquals(4, polls.get());
    }

    public void testNotCancelledProcessesAllFiles() {
        StorageEntry e1 = new StorageEntry(StoragePath.of("s3://b/a.parquet"), 100, Instant.EPOCH);
        StorageEntry e2 = new StorageEntry(StoragePath.of("s3://b/b.parquet"), 100, Instant.EPOCH);
        StorageEntry e3 = new StorageEntry(StoragePath.of("s3://b/c.parquet"), 100, Instant.EPOCH);
        FileList fileList = GlobExpander.fileListOf(List.of(e1, e2, e3), "s3://b/*.parquet");

        SplitDiscoveryContext ctx = new SplitDiscoveryContext(
            null,
            fileList,
            Map.of(),
            Map.of(),
            PartitionMetadata.EMPTY,
            List.of(),
            ExternalSchema.EMPTY,
            null,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE
        );

        assertEquals(3, provider.discoverSplits(ctx).splits().size());
    }

    // -- the matcher may only ever fail to prune; these pin the cases where it used to prune a matching file --

    /**
     * Integral partition values must be compared as longs, not doubles. Above 2^53 a double cannot separate adjacent
     * longs, so {@code 9007199254740992 == 9007199254740993} came out TRUE, {@code !=} came out FALSE, and a file
     * whose every row matches the filter was pruned away. A LONG partition column holding epoch-micros or snowflake
     * ids reaches this range routinely.
     */
    public void testLargeLongPartitionValuesAreNotCollapsedByDoublePrecision() {
        Map<String, Object> values = Map.of("ts", 9007199254740992L);
        Literal adjacent = new Literal(SRC, 9007199254740993L, DataType.LONG);

        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(new Equals(SRC, fieldAttr("ts"), adjacent), values));
        assertTrue(
            "ts != <adjacent long> is TRUE, so the file must be kept — pruning it drops every matching row",
            FileSplitProvider.matchesPartitionFilters(values, List.of(new NotEquals(SRC, fieldAttr("ts"), adjacent)))
        );
        assertTrue(
            "ts < <adjacent long> is TRUE, so the file must be kept",
            FileSplitProvider.matchesPartitionFilters(values, List.of(new LessThan(SRC, fieldAttr("ts"), adjacent)))
        );
    }

    /**
     * Keyword ranges must order by UTF-8 bytes, the way ES|QL orders keywords. {@link String#compareTo} orders by
     * UTF-16 code units, which puts a supplementary-plane character (its leading surrogate, 0xD83D) <em>below</em>
     * a private-use char like U+E000 — the opposite of the engine's answer. The file would be pruned while its rows
     * satisfy the predicate.
     */
    public void testKeywordRangeUsesUtf8ByteOrderNotUtf16() {
        Map<String, Object> values = Map.of("region", "\uD83D\uDE00"); // U+1F600 GRINNING FACE, above the BMP
        Literal privateUse = new Literal(SRC, new BytesRef("\uE000"), DataType.KEYWORD); // U+E000, top of the BMP

        assertEquals(
            "U+1F600 > U+E000 by code point, so the row matches and the file must be kept",
            Boolean.TRUE,
            FileSplitProvider.evaluateFilter(new GreaterThan(SRC, fieldAttr("region"), privateUse), values)
        );
    }

    /**
     * A literal on the left of an asymmetric operator keeps its side. Applying the comparator with the column first
     * would evaluate {@code year > 2024} for {@code 2024 > year} — the exact inverse, pruning precisely the files
     * that match. {@code LiteralsOnTheRight} normalizes this away upstream, so the matcher is never handed this shape
     * today; it must still not be wrong if it is.
     */
    public void testLiteralOnTheLeftKeepsOperandOrder() {
        Map<String, Object> values = Map.of("year", 2020);

        // 2024 > year -> 2024 > 2020 -> TRUE (the file matches, and must be kept)
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(new GreaterThan(SRC, intLiteral(2024), fieldAttr("year")), values));
        // 2024 < year -> 2024 < 2020 -> FALSE (the file cannot match, and may be pruned)
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(new LessThan(SRC, intLiteral(2024), fieldAttr("year")), values));
    }

    /**
     * A compressed file whose codec finds no block boundaries falls back to one whole-file split, and that
     * split still states its position.
     * <p>
     * Pinned at the producer rather than through the position helpers: a whole-file split with no keys is
     * currently rescued by the compatibility path for splits from older coordinators, so an unstamped
     * producer looks correct until that path is deleted — at which point the file's final record would go
     * missing again with every other test still green.
     */
    public void testCompressedFallbackWithNoBoundariesStampsPosition() {
        assertWholeFileSplitStamped(splitsFromCompressedFallback());
    }

    private static List<ExternalSplit> splitsFromCompressedFallback() {
        // A codec that reports no block boundaries at all sends the provider down its whole-file fallback.
        DecompressionCodecRegistry codecRegistry = new DecompressionCodecRegistry();
        codecRegistry.register(new FakeSplittableCodec(new long[0]));
        FileSplitProvider splitter = new FileSplitProvider(
            FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
            codecRegistry,
            createMockStorageRegistry(),
            new FormatReaderRegistry(codecRegistry),
            Settings.EMPTY
        );
        StorageEntry entry = new StorageEntry(StoragePath.of("s3://b/noboundaries.ndjson.bz2"), 1_000_000L, Instant.EPOCH);
        return splitter.discoverSplits(
            new SplitDiscoveryContext(
                null,
                GlobExpander.fileListOf(List.of(entry), "s3://b/*.ndjson.bz2"),
                Map.of(),
                PartitionMetadata.EMPTY,
                List.of()
            )
        ).splits();
    }

    private static void assertWholeFileSplitStamped(List<ExternalSplit> splits) {
        assertEquals("the fallback emits exactly one whole-file split", 1, splits.size());
        FileSplit whole = (FileSplit) splits.get(0);
        assertEquals(0, whole.offset());
        assertEquals("true", whole.config().get(FileSplitProvider.FIRST_SPLIT_KEY));
        assertEquals("true", whole.config().get(FileSplitProvider.LAST_SPLIT_KEY));
    }

    /**
     * Every shape of split this class can produce, with the position it must report.
     * <p>
     * Split position used to be re-derived at each consumer under differing rules, so a whole-file read
     * answered "first" in one place and "not last" in another — and readers discarded its final record.
     * This table is the single statement of the contract. <b>A new split shape must add a row here.</b>
     */
    public void testSplitPositionAcrossEveryProducibleShape() {
        StoragePath p = StoragePath.of("s3://b/f.ndjson");

        // Whole file: owns both ends.
        assertPosition("stamped whole-file", split(p, 0, 100, Map.of("_first_split", "true", "_last_split", "true")), true, true);

        // Newline-aligned macro-splits: the edges are stamped, the middle is stamped as neither.
        Map<String, Object> ram = Map.of("_record_aligned_macro_split", "true");
        assertPosition("newline macro first", split(p, 0, 40, withKeys(ram, "_first_split")), true, false);
        assertPosition("newline macro middle", split(p, 40, 40, ram), false, false);
        assertPosition("newline macro last", split(p, 80, 20, withKeys(ram, "_last_split")), false, true);

        // Compressed block-aligned macro-splits. The first starts at offset 0, so an offset-based rule
        // would call it whole-file; its protocol key is what rules it out.
        Map<String, Object> cos = Map.of("_compressed_offset_split", "true");
        assertPosition("compressed macro first", split(p, 0, 40, withKeys(cos, "_first_split")), true, false);
        assertPosition("compressed macro middle", split(p, 40, 40, cos), false, false);
        assertPosition("compressed macro last", split(p, 80, 20, withKeys(cos, "_last_split")), false, true);

        // Range splits carry no position keys by design — byte ranges are not a record-boundary protocol.
        Map<String, Object> range = Map.of("_range_split", "true");
        assertPosition("range split at offset 0", split(p, 0, 40, range), true, false);
        assertPosition("range split mid-file", split(p, 40, 40, range), false, false);

        // A split from a coordinator that predates position stamping: recognised by the BWC belt.
        assertPosition("legacy unstamped whole-file", split(p, 0, 100, Map.of()), true, true);
    }

    /** The belt must recognise only genuine whole-file splits — anything covering part of a file is excluded. */
    public void testLegacyBeltExcludesEveryPartialFileShape() {
        StoragePath p = StoragePath.of("s3://b/f.ndjson");
        assertFalse("mid-file offset is never whole-file", FileSplitProvider.isLastInFile(split(p, 500, 40, Map.of())));
        assertFalse(
            "record-aligned macro at offset 0 is not whole-file",
            FileSplitProvider.isLastInFile(split(p, 0, 40, Map.of("_record_aligned_macro_split", "true")))
        );
        assertFalse(
            "compressed macro at offset 0 is not whole-file",
            FileSplitProvider.isLastInFile(split(p, 0, 40, Map.of("_compressed_offset_split", "true")))
        );
        assertFalse(
            "range split at offset 0 is not whole-file",
            FileSplitProvider.isLastInFile(split(p, 0, 40, Map.of("_range_split", "true")))
        );
        // An explicit stamp always wins over the belt's inference.
        assertTrue(FileSplitProvider.isLastInFile(split(p, 500, 40, Map.of("_last_split", "true"))));
    }

    private static void assertPosition(String shape, FileSplit split, boolean first, boolean last) {
        assertEquals(shape + ": isFirstInFile", first, FileSplitProvider.isFirstInFile(split));
        assertEquals(shape + ": isLastInFile", last, FileSplitProvider.isLastInFile(split));
    }

    private static FileSplit split(StoragePath path, long offset, long length, Map<String, Object> config) {
        return new FileSplit("file", path, offset, length, ".ndjson", config, Map.of());
    }

    private static Map<String, Object> withKeys(Map<String, Object> base, String... extra) {
        Map<String, Object> out = new HashMap<>(base);
        for (String k : extra) {
            out.put(k, "true");
        }
        return out;
    }

    // -- helpers --

    private static final Source SRC = Source.EMPTY;

    public void testFileMissingTheFilteredColumnIsSkippedForEveryMvForm() {
        // A schema-union file that lacks the column: each mv_ form is the empty set there, so it is false for every
        // row and the file can be skipped unread. Before the forms were recognised here they fell through and the
        // file was opened and scanned for nothing.
        Set<String> present = Set.of("id", "other");
        FieldAttribute region = new FieldAttribute(
            SRC,
            "region",
            new EsField("region", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        Literal zoo = new Literal(SRC, new BytesRef("zoo"), DataType.KEYWORD);
        List<Expression> forms = List.of(
            new MvContains(SRC, region, zoo),
            new MvIntersects(SRC, region, new Literal(SRC, List.of(new BytesRef("zoo")), DataType.KEYWORD)),
            new MvInRange(SRC, region, zoo, zoo),
            new MvGreater(SRC, region, zoo),
            new MvLess(SRC, region, zoo)
        );
        for (Expression form : forms) {
            assertTrue(form.toString(), FileSplitProvider.skipIfFilterOnMissingColumns(List.of(form), present));
        }
        // Control: the same forms over a column the file does have are not a reason to skip it.
        FieldAttribute id = new FieldAttribute(
            SRC,
            "id",
            new EsField("id", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        assertFalse(FileSplitProvider.skipIfFilterOnMissingColumns(List.of(new MvContains(SRC, id, zoo)), present));
    }

    public void testMvContainsWithAColumnOperandKeepsAFileMissingTheField() {
        // The empty set contains the empty set: mv_contains(missing, other) is true on every row where other is null,
        // so a file lacking the field can still match and must be read.
        Set<String> present = Set.of("id", "other");
        FieldAttribute region = new FieldAttribute(
            SRC,
            "region",
            new EsField("region", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        FieldAttribute other = new FieldAttribute(
            SRC,
            "other",
            new EsField("other", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        assertFalse(FileSplitProvider.skipIfFilterOnMissingColumns(List.of(new MvContains(SRC, region, other)), present));
    }

    public void testSignedZeroPartitionIsNotConfidentlyPruned() {
        // ES|QL's double evaluators compare primitives, where IEEE 754 equates -0.0 and 0.0, so every row of a d=-0.0
        // file satisfies d >= 0.0. The file layer has no retained filter: a confident FALSE here drops the file and
        // nothing can put its rows back. A d=-0.0 directory is reachable -- StringUtils.parseDouble accepts it, and
        // types the partition DOUBLE -- while NaN and infinity are rejected there and type as KEYWORD instead.
        FieldAttribute d = new FieldAttribute(
            SRC,
            "d",
            new EsField("d", DataType.DOUBLE, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        Literal zero = new Literal(SRC, 0.0, DataType.DOUBLE);
        Literal minusZero = new Literal(SRC, -0.0, DataType.DOUBLE);
        Literal hundred = new Literal(SRC, 100.0, DataType.DOUBLE);
        Literal minusHundred = new Literal(SRC, -100.0, DataType.DOUBLE);
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(new MvInRange(SRC, d, zero, hundred), Map.of("d", -0.0)));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(new MvInRange(SRC, d, minusHundred, minusZero), Map.of("d", 0.0)));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(new MvContains(SRC, d, zero), Map.of("d", -0.0)));
        // The scalar siblings share the comparator and are corrected by the same change.
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(new Equals(SRC, d, zero, null), Map.of("d", -0.0)));
        assertEquals(Boolean.TRUE, FileSplitProvider.evaluateFilter(new GreaterThanOrEqual(SRC, d, zero, null), Map.of("d", -0.0)));
        // Positive control: an ordinary double outside the range is still a confident prune.
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(new MvInRange(SRC, d, zero, hundred), Map.of("d", -1.5)));
    }

    // --- _score: per-row, must never certify a discovery-time comparison ---

    public void testScoreMetadataAttributeNeverCertifiesAComparison() {
        Expression filter = new GreaterThan(SRC, metadataAttr(ExternalMetadataColumns.SCORE), new Literal(SRC, 1.5, DataType.DOUBLE), null);
        assertNull(FileSplitProvider.evaluateFilter(filter, Map.of(ExternalMetadataColumns.SCORE, 0.0d)));
    }

    public void testScorePhysicalColumnStillPrunesNormally() {
        Expression filter = new Equals(
            SRC,
            new ReferenceAttribute(SRC, ExternalMetadataColumns.SCORE, DataType.KEYWORD),
            new Literal(SRC, new BytesRef("b"), DataType.KEYWORD)
        );
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(filter, Map.of(ExternalMetadataColumns.SCORE, new BytesRef("a"))));
    }

    public void testScoreHintDoesNotBlockPruningOnAConjunct() {
        Expression filter = new And(
            SRC,
            new Equals(SRC, fieldAttr("year"), intLiteral(2023)),
            new GreaterThan(SRC, metadataAttr(ExternalMetadataColumns.SCORE), new Literal(SRC, 1.5, DataType.DOUBLE), null)
        );
        assertEquals(Boolean.FALSE, FileSplitProvider.evaluateFilter(filter, Map.of("year", 2024, ExternalMetadataColumns.SCORE, 0.0d)));
    }

    /**
     * A span discovered by the provider, not a hand-built config. The first split starts at offset 0, so
     * {@code isFirstInFile} is true and {@code isLastInFile} is false. Without {@code _file_length} the length
     * hint is null and the read can HEAD. {@link FileSplit#length()} is the view span, not the file.
     */
    private static void assertSpanSplitsStampFullFileLength(List<ExternalSplit> splits, StoragePath path, long fileLength) {
        assertTrue(splits.size() > 1);
        for (ExternalSplit split : splits) {
            assertEquals(Long.toString(fileLength), ((FileSplit) split).config().get(FileSplitProvider.FILE_LENGTH_KEY));
        }
        FileSplit first = (FileSplit) splits.get(0);
        assertEquals(0L, first.offset());
        assertTrue(first.length() < fileLength);
        StorageObject delegate = mock(StorageObject.class);
        StorageProvider storage = mock(StorageProvider.class);
        when(storage.newObject(path, fileLength)).thenReturn(delegate);
        assertSame(delegate, FileSplitProvider.newObjectForFile(storage, first));
        verify(storage).newObject(path, fileLength);
        verify(storage, never()).newObject(path);
        verify(storage, never()).newObject(eq(path), eq(first.length()));
    }

    private static SplitDiscoveryContext locationFilterContext(
        FileList fileList,
        Set<String> metadataNames,
        Set<String> retained,
        List<Expression> filters
    ) {
        return new SplitDiscoveryContext(
            null,
            fileList,
            Map.of(),
            Map.of(),
            PartitionMetadata.EMPTY,
            filters,
            ExternalSchema.EMPTY,
            null,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE,
            metadataNames,
            retained
        );
    }

    private static SplitDiscoveryContext retainedContext(
        FileList fileList,
        PartitionMetadata partitions,
        Set<String> retained,
        List<Expression> filters
    ) {
        return new SplitDiscoveryContext(
            null,
            fileList,
            Map.of(),
            Map.of(),
            partitions,
            filters,
            ExternalSchema.EMPTY,
            null,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE,
            Set.of(),
            retained
        );
    }

    private static ExternalSplit splitWithRange(String uri, String column, Object min, Object max) {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);
        stats.put(SourceStatisticsSerializer.columnMinKey(column), min);
        stats.put(SourceStatisticsSerializer.columnMaxKey(column), max);
        stats.put(SourceStatisticsSerializer.columnNullCountKey(column), 0L);
        stats.put(SourceStatisticsSerializer.columnValueCountKey(column), 100L);
        return FileSplit.withStatisticsAndReadSchema("file", StoragePath.of(uri), 0, 100, "parquet", Map.of(), Map.of(), null, stats, null);
    }

    private static FieldAttribute fieldAttr(String name) {
        return new FieldAttribute(SRC, name, new EsField(name, DataType.INTEGER, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
    }

    private static Expression timestampRange(long startMillis, long endMillis) {
        FieldAttribute ts = new FieldAttribute(
            SRC,
            "@timestamp",
            new EsField("@timestamp", DataType.DATETIME, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
        );
        return new And(
            SRC,
            new GreaterThanOrEqual(SRC, ts, new Literal(SRC, startMillis, DataType.DATETIME)),
            new LessThan(SRC, ts, new Literal(SRC, endMillis, DataType.DATETIME))
        );
    }

    private static FieldAttribute keywordField(String name) {
        return new FieldAttribute(SRC, name, new EsField(name, DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
    }

    private static Attribute fileMeta(String name) {
        return new ExternalMetadataAttribute(SRC, name, DataType.KEYWORD);
    }

    private static Literal intLiteral(int value) {
        return new Literal(SRC, value, DataType.INTEGER);
    }

    private static DatasetField refAttr(String name) {
        return datasetColumn(name, DataType.KEYWORD, false);
    }

    private static Attribute metadataAttr(String name) {
        return new ExternalMetadataAttribute(SRC, name, MetadataAttribute.dataType(name));
    }

    /**
     * The file's version rides in each split's config, as the file length does, so a split on a data node addresses the
     * footer of the version the coordinator listed. A file with no version keeps the query's config as it is.
     */
    /** A file's version alone is not a query option, so a query with no options still has no inline config. */
    public void testFileVersionAloneIsNotQueryConfig() {
        assertFalse(FileSplitProvider.carriesQueryConfig(FileSplitProvider.withFileVersion(Map.of(), "etag-7")));
        assertTrue(FileSplitProvider.carriesQueryConfig(FileSplitProvider.withFileVersion(Map.of("format", "parquet"), "etag-7")));
    }

    public void testFileVersionIsCarriedInTheSplitConfig() {
        Map<String, Object> query = Map.of("format", "parquet");
        assertSame("no version: the query's config, unchanged", query, FileSplitProvider.withFileVersion(query, null));
        Map<String, Object> versioned = FileSplitProvider.withFileVersion(query, "etag-7");
        assertEquals("etag-7", versioned.get(FileSplitProvider.FILE_VERSION_KEY));
        assertEquals("the query's own keys are kept", "parquet", versioned.get("format"));
        assertNull("the query's config is not modified", query.get(FileSplitProvider.FILE_VERSION_KEY));
    }

    /**
     * Eager Phase-2 listing over mixed folder depths with a depth-stamped template sample schema:
     * deep files must read {@code null} (never {@code 15}) and surface the distinct sampled-depth
     * warning, while matching-depth non-fitting files still surface their type-fit warning (and
     * never the misleading every-row-null message).
     */
    public void testEagerTemplateDepthMismatchReadsNullAndEmitsDepthWarning() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        payloads.put("f0.parquet", new byte[2000]);
        payloads.put("f1.parquet", new byte[2000]);
        payloads.put("b.parquet", new byte[2000]);
        payloads.put("g.parquet", new byte[2000]);
        List<StorageEntry> everyFile = List.of(
            new StorageEntry(StoragePath.of("s3://b/logs/2024/f0.parquet"), 2000, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/logs/2024/f1.parquet"), 2000, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/logs/not_a_year/b.parquet"), 2000, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/logs/2024/01/15/g.parquet"), 2000, Instant.EPOCH)
        );
        List<StorageEntry> prefix = everyFile.subList(0, 2);
        Map<String, Object> config = Map.of(
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            "template",
            PartitionConfig.CONFIG_PARTITIONING_PATH,
            "{year}"
        );
        PartitionMetadata sampleMeta = new TemplatePartitionDetector("{year}").detect(prefix, w -> {});
        assertEquals(2, sampleMeta.templateDepth());

        ExternalSchema anchor = new ExternalSchema(List.of(datasetColumn("v", DataType.LONG, false)));
        SplitDiscoveryContext handed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(anchor.attributes(), "parquet", "s3://b/logs/" + "**/*.parquet"),
            GlobExpander.truncatedFileListOf(prefix, "s3://b/logs/" + "**/*.parquet"),
            Map.of(prefix.get(0).path(), new SchemaReconciliation.FileSchemaInfo(anchor, null, null)),
            config,
            sampleMeta,
            List.of(),
            ExternalSchema.EMPTY
        );
        FileSplitProvider provider = rangeAwareProvider(
            createMockRangeReader(List.of(new SplitRange(0, 2000))),
            null,
            Settings.EMPTY,
            createMultiFileStorageRegistry(payloads, null, everyFile)
        );

        SplitDiscoveryResult result = provider.discoverSplits(handed);
        assertEquals(4, result.splits().size());
        Map<String, Object> years = new HashMap<>();
        for (ExternalSplit raw : result.splits()) {
            FileSplit split = (FileSplit) raw;
            years.put(split.path().toString(), split.partitionValues().get("year"));
        }
        assertEquals(2024, years.get("s3://b/logs/2024/f0.parquet"));
        assertEquals(2024, years.get("s3://b/logs/2024/f1.parquet"));
        assertNull("same-depth non-fitting file must read null", years.get("s3://b/logs/not_a_year/b.parquet"));
        assertNull("deep file must read null, never day=15", years.get("s3://b/logs/2024/01/15/g.parquet"));
        assertTrue(
            "must emit template-depth warning: " + result.warnings(),
            result.warnings()
                .stream()
                .anyMatch(
                    w -> w.contains("sampled folder depth (2)") && w.contains("partition_path") && w.contains("logs/2024/01/15/g.parquet")
                )
        );
        assertTrue(
            "must preserve type-fit warning for same-depth non-fitting value: " + result.warnings(),
            result.warnings().stream().anyMatch(w -> w.contains("do not fit the type the sample produced") && w.contains("not_a_year"))
        );
        assertFalse(
            "must not claim every row reads null when matching-depth rows bind 2024: " + result.warnings(),
            result.warnings().stream().anyMatch(w -> w.contains("every row reads null"))
        );
        assertFalse(
            "must not conflate sampled folder depth with template length: " + result.warnings(),
            result.warnings().stream().anyMatch(w -> w.contains("binds the last"))
        );
    }

    /**
     * When {@code AUTO} chose the template detector over a depth-2 sample, later files with
     * same-name Hive {@code key=value} directories at either matching or mismatched depth must
     * still bind exclusively through the template rather than returning Hive {@code 1999}.
     */
    public void testEagerAutoTemplateIgnoresConflictingHiveKeys() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        payloads.put("a.parquet", new byte[2000]);
        payloads.put("b.parquet", new byte[2000]);
        payloads.put("c.parquet", new byte[2000]);
        List<StorageEntry> everyFile = List.of(
            new StorageEntry(StoragePath.of("s3://b/logs/2024/a.parquet"), 2000, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/logs/year=1999/b.parquet"), 2000, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/logs/year=1999/01/c.parquet"), 2000, Instant.EPOCH)
        );
        List<StorageEntry> prefix = everyFile.subList(0, 1);
        Map<String, Object> config = Map.of(
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            "auto",
            PartitionConfig.CONFIG_PARTITIONING_PATH,
            "{year}"
        );
        PartitionConfig parsed = PartitionConfig.fromConfig(config);
        PartitionMetadata sampleMeta = new AutoPartitionDetector(parsed).detect(prefix, w -> {});
        assertEquals(2, sampleMeta.templateDepth());

        ExternalSchema anchor = new ExternalSchema(List.of(datasetColumn("v", DataType.LONG, false)));
        SplitDiscoveryContext handed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(anchor.attributes(), "parquet", "s3://b/logs/" + "**/*.parquet"),
            GlobExpander.truncatedFileListOf(prefix, "s3://b/logs/" + "**/*.parquet"),
            Map.of(prefix.get(0).path(), new SchemaReconciliation.FileSchemaInfo(anchor, null, null)),
            config,
            sampleMeta,
            List.of(),
            ExternalSchema.EMPTY
        );
        FileSplitProvider provider = rangeAwareProvider(
            createMockRangeReader(List.of(new SplitRange(0, 2000))),
            null,
            Settings.EMPTY,
            createMultiFileStorageRegistry(payloads, null, everyFile)
        );

        SplitDiscoveryResult result = provider.discoverSplits(handed);
        assertEquals(3, result.splits().size());
        Map<String, Object> years = new HashMap<>();
        for (ExternalSplit raw : result.splits()) {
            FileSplit split = (FileSplit) raw;
            years.put(split.path().toString(), split.partitionValues().get("year"));
        }
        assertEquals(2024, years.get("s3://b/logs/2024/a.parquet"));
        assertNull("matching-depth year=1999 must not bypass template provenance", years.get("s3://b/logs/year=1999/b.parquet"));
        assertNull("mismatched-depth year=1999 must read null, never 1999", years.get("s3://b/logs/year=1999/01/c.parquet"));
        assertTrue(
            "must emit sampled folder depth warning: " + result.warnings(),
            result.warnings().stream().anyMatch(w -> w.contains("sampled folder depth (2)") && w.contains("logs/year=1999/01/c.parquet"))
        );
        assertFalse(
            "must not claim every row reads null: " + result.warnings(),
            result.warnings().stream().anyMatch(w -> w.contains("every row reads null"))
        );
    }

    /**
     * Eager Hive listing whose full detection returns empty because of a missing key alongside valid
     * and non-fitting files: valid rows still bind {@code 1}, missing/non-fitting rows read {@code null},
     * and both missing-key and type-fit warnings fire without the misleading every-row-null message.
     */
    public void testEagerHiveEmptyDetectionReportsBothMissingKeyAndTypeMismatch() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        payloads.put("a.parquet", new byte[2000]);
        payloads.put("b.parquet", new byte[2000]);
        payloads.put("c.parquet", new byte[2000]);
        List<StorageEntry> everyFile = List.of(
            new StorageEntry(StoragePath.of("s3://b/hive/p=1/a.parquet"), 2000, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/hive/q=2/b.parquet"), 2000, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/hive/p=us/c.parquet"), 2000, Instant.EPOCH)
        );
        List<StorageEntry> prefix = everyFile.subList(0, 1);
        Map<String, Object> config = Map.of(PartitionConfig.CONFIG_PARTITIONING_DETECTION, "hive");
        PartitionMetadata sampleMeta = HivePartitionDetector.INSTANCE.detect(prefix, w -> {});
        assertEquals(Map.of("p", DataType.INTEGER), sampleMeta.partitionColumns());

        ExternalSchema anchor = new ExternalSchema(List.of(datasetColumn("v", DataType.LONG, false)));
        SplitDiscoveryContext handed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(anchor.attributes(), "parquet", "s3://b/hive/*/*.parquet"),
            GlobExpander.truncatedFileListOf(prefix, "s3://b/hive/*/*.parquet"),
            Map.of(prefix.get(0).path(), new SchemaReconciliation.FileSchemaInfo(anchor, null, null)),
            config,
            sampleMeta,
            List.of(),
            ExternalSchema.EMPTY
        );
        FileSplitProvider provider = rangeAwareProvider(
            createMockRangeReader(List.of(new SplitRange(0, 2000))),
            null,
            Settings.EMPTY,
            createMultiFileStorageRegistry(payloads, null, everyFile)
        );

        SplitDiscoveryResult result = provider.discoverSplits(handed);
        assertEquals(3, result.splits().size());
        Map<String, Object> ps = new HashMap<>();
        for (ExternalSplit raw : result.splits()) {
            FileSplit split = (FileSplit) raw;
            ps.put(split.path().toString(), split.partitionValues().get("p"));
        }
        assertEquals(1, ps.get("s3://b/hive/p=1/a.parquet"));
        assertNull(ps.get("s3://b/hive/q=2/b.parquet"));
        assertNull(ps.get("s3://b/hive/p=us/c.parquet"));
        assertTrue(
            "must emit missing-key warning: " + result.warnings(),
            result.warnings()
                .stream()
                .anyMatch(w -> w.contains("have no") && w.contains("key in their path") && w.contains("q=2/b.parquet"))
        );
        assertTrue(
            "must emit type-fit warning: " + result.warnings(),
            result.warnings().stream().anyMatch(w -> w.contains("do not fit the type the sample produced") && w.contains("us"))
        );
        assertFalse(
            "must not claim every row reads null when valid row binds 1: " + result.warnings(),
            result.warnings().stream().anyMatch(w -> w.contains("every row reads null"))
        );
    }

    public void testEagerHiveAllNullReboundValuesStillReportsMissingKeyAndTypeMismatch() throws Exception {
        Map<String, byte[]> payloads = new HashMap<>();
        payloads.put("a.parquet", new byte[2000]);
        payloads.put("b.parquet", new byte[2000]);
        payloads.put("c.parquet", new byte[2000]);
        List<StorageEntry> everyFile = List.of(
            new StorageEntry(StoragePath.of("s3://b/hive/p=__HIVE_DEFAULT_PARTITION__/a.parquet"), 2000, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/hive/q=2/b.parquet"), 2000, Instant.EPOCH),
            new StorageEntry(StoragePath.of("s3://b/hive/p=us/c.parquet"), 2000, Instant.EPOCH)
        );
        List<StorageEntry> prefix = everyFile.subList(0, 1);
        Map<String, Object> config = Map.of(
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            "hive",
            PartitionConfig.CONFIG_PARTITION_TYPES,
            "p:integer"
        );
        PartitionMetadata sampleMeta = HivePartitionDetector.of(Map.of("p", DataType.INTEGER)).detect(prefix, w -> {});
        assertEquals(Map.of("p", DataType.INTEGER), sampleMeta.partitionColumns());

        ExternalSchema anchor = new ExternalSchema(List.of(datasetColumn("v", DataType.LONG, false)));
        SplitDiscoveryContext handed = new SplitDiscoveryContext(
            new SimpleSourceMetadata(anchor.attributes(), "parquet", "s3://b/hive/*/*.parquet"),
            GlobExpander.truncatedFileListOf(prefix, "s3://b/hive/*/*.parquet"),
            Map.of(prefix.get(0).path(), new SchemaReconciliation.FileSchemaInfo(anchor, null, null)),
            config,
            sampleMeta,
            List.of(),
            ExternalSchema.EMPTY
        );
        FileSplitProvider provider = rangeAwareProvider(
            createMockRangeReader(List.of(new SplitRange(0, 2000))),
            null,
            Settings.EMPTY,
            createMultiFileStorageRegistry(payloads, null, everyFile)
        );

        SplitDiscoveryResult result = provider.discoverSplits(handed);
        assertEquals(3, result.splits().size());
        assertTrue(
            "must emit missing-key warning even when all rebound values are null: " + result.warnings(),
            result.warnings()
                .stream()
                .anyMatch(w -> w.contains("have no") && w.contains("key in their path") && w.contains("q=2/b.parquet"))
        );
        assertTrue(
            "must emit declared type-fit warning even when all rebound values are null: " + result.warnings(),
            result.warnings()
                .stream()
                .anyMatch(
                    w -> w.contains("do not fit the type [" + PartitionConfig.CONFIG_PARTITION_TYPES + "] declares for them")
                        && w.contains("us")
                )
        );
        assertFalse(
            "must not emit inferred type-fit warning for declared column: " + result.warnings(),
            result.warnings().stream().anyMatch(w -> w.contains("do not fit the type the sample produced"))
        );
    }
}
