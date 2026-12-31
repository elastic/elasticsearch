/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.BreakingBytesRefBuilder;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.topn.SharedMinCompetitive;
import org.elasticsearch.compute.operator.topn.SharedNumericThreshold;
import org.elasticsearch.compute.operator.topn.TopNEncoder;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.glob.ExclusionConfig;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness;
import org.elasticsearch.xpack.esql.datasources.glob.PlanningMemory;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThreshold;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceFactory;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.ListingResume;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PartitionSortKey;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;
import org.elasticsearch.xpack.esql.datasources.spi.SplitProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.scalar.math.Abs;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNByExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class BestFirstHiveListingTests extends ESTestCase {

    private static final Source SRC = Source.EMPTY;
    private static final Map<String, Object> FFW = Map.of("format", "csv", "schema_resolution", "first_file_wins");
    private static final Map<String, Object> PARQUET_FFW = Map.of("format", "parquet", "schema_resolution", "first_file_wins");

    // -------------------------------------------------------------------------
    // HivePartitionFolderOrder unit tests
    // -------------------------------------------------------------------------

    public void testTrySortSlotsTypedNumericOrderingAndNegatives() {
        List<GlobExpander.Slot> slots = List.of(
            folder("s3://bucket/data/year=9"),
            folder("s3://bucket/data/year=10"),
            folder("s3://bucket/data/year=2"),
            folder("s3://bucket/data/year=-10"),
            folder("s3://bucket/data/year=-2"),
            folder("s3://bucket/data/year=0")
        );

        PartitionSortKey desc = new PartitionSortKey("year", DataType.INTEGER, false, false);
        List<GlobExpander.Slot> sortedDesc = HivePartitionFolderOrder.trySortSlots(slots, desc, Map.of());
        assertNotNull(sortedDesc);
        assertEquals(
            List.of(
                "s3://bucket/data/year=10",
                "s3://bucket/data/year=9",
                "s3://bucket/data/year=2",
                "s3://bucket/data/year=0",
                "s3://bucket/data/year=-2",
                "s3://bucket/data/year=-10"
            ),
            folderPaths(sortedDesc)
        );

        PartitionSortKey asc = new PartitionSortKey("year", DataType.INTEGER, true, true);
        List<GlobExpander.Slot> sortedAsc = HivePartitionFolderOrder.trySortSlots(slots, asc, Map.of());
        assertNotNull(sortedAsc);
        assertEquals(
            List.of(
                "s3://bucket/data/year=-10",
                "s3://bucket/data/year=-2",
                "s3://bucket/data/year=0",
                "s3://bucket/data/year=2",
                "s3://bucket/data/year=9",
                "s3://bucket/data/year=10"
            ),
            folderPaths(sortedAsc)
        );
    }

    public void testTrySortSlotsLongDoubleBooleanKeywordAndUnsignedLong() {
        // LONG
        List<GlobExpander.Slot> longSlots = List.of(
            folder("s3://bucket/data/id=9"),
            folder("s3://bucket/data/id=10000000000"),
            folder("s3://bucket/data/id=200")
        );
        assertEquals(
            List.of("s3://bucket/data/id=10000000000", "s3://bucket/data/id=200", "s3://bucket/data/id=9"),
            folderPaths(HivePartitionFolderOrder.trySortSlots(longSlots, new PartitionSortKey("id", DataType.LONG, false, false), Map.of()))
        );

        // UNSIGNED_LONG (unsigned comparison > Long.MAX_VALUE)
        List<GlobExpander.Slot> ulongSlots = List.of(
            folder("s3://bucket/data/u=1"),
            folder("s3://bucket/data/u=18446744073709551615"),
            folder("s3://bucket/data/u=9223372036854775807")
        );
        assertEquals(
            List.of("s3://bucket/data/u=18446744073709551615", "s3://bucket/data/u=9223372036854775807", "s3://bucket/data/u=1"),
            folderPaths(
                HivePartitionFolderOrder.trySortSlots(ulongSlots, new PartitionSortKey("u", DataType.UNSIGNED_LONG, false, false), Map.of())
            )
        );

        // DOUBLE
        List<GlobExpander.Slot> dblSlots = List.of(
            folder("s3://bucket/data/d=1.5"),
            folder("s3://bucket/data/d=-3.25"),
            folder("s3://bucket/data/d=10.0")
        );
        assertEquals(
            List.of("s3://bucket/data/d=10.0", "s3://bucket/data/d=1.5", "s3://bucket/data/d=-3.25"),
            folderPaths(HivePartitionFolderOrder.trySortSlots(dblSlots, new PartitionSortKey("d", DataType.DOUBLE, false, false), Map.of()))
        );

        // BOOLEAN
        List<GlobExpander.Slot> boolSlots = List.of(folder("s3://bucket/data/flag=false"), folder("s3://bucket/data/flag=true"));
        assertEquals(
            List.of("s3://bucket/data/flag=true", "s3://bucket/data/flag=false"),
            folderPaths(
                HivePartitionFolderOrder.trySortSlots(boolSlots, new PartitionSortKey("flag", DataType.BOOLEAN, false, false), Map.of())
            )
        );

        // KEYWORD (dates and strings)
        List<GlobExpander.Slot> kwSlots = List.of(
            folder("s3://bucket/data/dt=2024-01-01"),
            folder("s3://bucket/data/dt=2026-03-15"),
            folder("s3://bucket/data/dt=2025-12-31")
        );
        assertEquals(
            List.of("s3://bucket/data/dt=2026-03-15", "s3://bucket/data/dt=2025-12-31", "s3://bucket/data/dt=2024-01-01"),
            folderPaths(
                HivePartitionFolderOrder.trySortSlots(kwSlots, new PartitionSortKey("dt", DataType.KEYWORD, false, false), Map.of())
            )
        );
    }

    public void testTrySortSlotsNullOrderingAndDeclaredUnfitCoercion() {
        List<GlobExpander.Slot> slots = List.of(
            folder("s3://bucket/data/year=2024"),
            folder("s3://bucket/data/year=" + HivePartitionDetector.HIVE_DEFAULT_PARTITION),
            folder("s3://bucket/data/year=2026"),
            folder("s3://bucket/data/year=not_a_year")
        );

        // Undeclared invalid value -> fail closed (returns null)
        assertNull(HivePartitionFolderOrder.trySortSlots(slots, new PartitionSortKey("year", DataType.INTEGER, false, false), Map.of()));

        // Declared invalid value -> coerced to SQL NULL and ordered by nullsFirst
        Map<String, DataType> declared = Map.of("year", DataType.INTEGER);
        List<GlobExpander.Slot> nullsLast = HivePartitionFolderOrder.trySortSlots(
            slots,
            new PartitionSortKey("year", DataType.INTEGER, false, false),
            declared
        );
        assertNotNull(nullsLast);
        assertEquals(
            List.of(
                "s3://bucket/data/year=2026",
                "s3://bucket/data/year=2024",
                "s3://bucket/data/year=__HIVE_DEFAULT_PARTITION__",
                "s3://bucket/data/year=not_a_year"
            ),
            folderPaths(nullsLast)
        );

        List<GlobExpander.Slot> nullsFirst = HivePartitionFolderOrder.trySortSlots(
            slots,
            new PartitionSortKey("year", DataType.INTEGER, false, true),
            declared
        );
        assertNotNull(nullsFirst);
        assertEquals(
            List.of(
                "s3://bucket/data/year=__HIVE_DEFAULT_PARTITION__",
                "s3://bucket/data/year=not_a_year",
                "s3://bucket/data/year=2026",
                "s3://bucket/data/year=2024"
            ),
            folderPaths(nullsFirst)
        );
    }

    public void testTrySortSlotsFallbackAndPreservesLeadingFiles() {
        PartitionSortKey desc = new PartitionSortKey("year", DataType.INTEGER, false, false);

        // Non-Hive folder -> fallback
        assertNull(
            HivePartitionFolderOrder.trySortSlots(
                List.of(folder("s3://bucket/data/year=2024"), folder("s3://bucket/data/raw")),
                desc,
                Map.of()
            )
        );

        // Wrong column name -> fallback
        assertNull(
            HivePartitionFolderOrder.trySortSlots(
                List.of(folder("s3://bucket/data/year=2024"), folder("s3://bucket/data/month=01")),
                desc,
                Map.of()
            )
        );

        // Slot.Range -> fallback
        GlobExpander.Slot.Range range = new GlobExpander.Slot.Range(StoragePath.of("s3://bucket/data/"), "", "a", "z");
        assertNull(HivePartitionFolderOrder.trySortSlots(List.of(folder("s3://bucket/data/year=2024"), range), desc, Map.of()));

        // Leading Slot.File preserved ahead of sorted folders
        GlobExpander.Slot.File leading = new GlobExpander.Slot.File(entry("s3://bucket/data/root.csv"));
        List<GlobExpander.Slot> mixed = List.of(leading, folder("s3://bucket/data/year=2024"), folder("s3://bucket/data/year=2026"));
        List<GlobExpander.Slot> sorted = HivePartitionFolderOrder.trySortSlots(mixed, desc, Map.of());
        assertNotNull(sorted);
        assertSame(leading, sorted.get(0));
        assertEquals("s3://bucket/data/year=2026", ((GlobExpander.Slot.Folder) sorted.get(1)).prefix().toString());
        assertEquals("s3://bucket/data/year=2024", ((GlobExpander.Slot.Folder) sorted.get(2)).prefix().toString());
    }

    public void testIsDominatedStrictnessNullsTypesAndUnsignedLong() {
        SharedNumericThreshold.Supplier numSupplier = new SharedNumericThreshold.Supplier(false, false);
        SharedNumericThreshold numChannel = numSupplier.get();
        DynamicThreshold descThreshold = new DynamicThreshold("year", ElementType.LONG, false, false, numChannel);
        PartitionSortKey yearDesc = new PartitionSortKey("year", DataType.INTEGER, false, false);

        // No bound yet
        assertFalse(HivePartitionFolderOrder.isDominated(folder("s3://bucket/data/year=2020"), yearDesc, descThreshold, Map.of()));

        numChannel.offer(2025L);
        assertTrue(HivePartitionFolderOrder.isDominated(folder("s3://bucket/data/year=2024"), yearDesc, descThreshold, Map.of()));
        // Tie is NEVER dominated
        assertFalse(HivePartitionFolderOrder.isDominated(folder("s3://bucket/data/year=2025"), yearDesc, descThreshold, Map.of()));
        assertFalse(HivePartitionFolderOrder.isDominated(folder("s3://bucket/data/year=2026"), yearDesc, descThreshold, Map.of()));
        // Known SQL NULL is NEVER dominated
        assertFalse(
            HivePartitionFolderOrder.isDominated(
                folder("s3://bucket/data/year=" + HivePartitionDetector.HIVE_DEFAULT_PARTITION),
                yearDesc,
                descThreshold,
                Map.of()
            )
        );
        // Declared unfit (SQL NULL) is NEVER dominated
        assertFalse(
            HivePartitionFolderOrder.isDominated(
                folder("s3://bucket/data/year=bad"),
                yearDesc,
                descThreshold,
                Map.of("year", DataType.INTEGER)
            )
        );
        // Column / direction mismatch -> false
        assertFalse(
            HivePartitionFolderOrder.isDominated(
                folder("s3://bucket/data/year=2024"),
                new PartitionSortKey("other", DataType.INTEGER, false, false),
                descThreshold,
                Map.of()
            )
        );
        assertFalse(
            HivePartitionFolderOrder.isDominated(
                folder("s3://bucket/data/year=2024"),
                new PartitionSortKey("year", DataType.INTEGER, true, false),
                descThreshold,
                Map.of()
            )
        );

        // UNSIGNED_LONG never dominated
        assertFalse(
            HivePartitionFolderOrder.isDominated(
                folder("s3://bucket/data/year=1"),
                new PartitionSortKey("year", DataType.UNSIGNED_LONG, false, false),
                descThreshold,
                Map.of()
            )
        );

        // DOUBLE uses sortable long
        SharedNumericThreshold.Supplier dblSupplier = new SharedNumericThreshold.Supplier(false, false);
        SharedNumericThreshold dblChannel = dblSupplier.get();
        dblChannel.offer(NumericUtils.doubleToSortableLong(5.5));
        DynamicThreshold dblThreshold = new DynamicThreshold("d", ElementType.DOUBLE, false, false, dblChannel);
        PartitionSortKey dblDesc = new PartitionSortKey("d", DataType.DOUBLE, false, false);
        assertTrue(HivePartitionFolderOrder.isDominated(folder("s3://bucket/data/d=5.4"), dblDesc, dblThreshold, Map.of()));
        assertFalse(HivePartitionFolderOrder.isDominated(folder("s3://bucket/data/d=5.5"), dblDesc, dblThreshold, Map.of()));
        assertFalse(HivePartitionFolderOrder.isDominated(folder("s3://bucket/data/d=6.0"), dblDesc, dblThreshold, Map.of()));

        // KEYWORD uses dominatesExact
        SharedMinCompetitive.KeyConfig keyConfig = new SharedMinCompetitive.KeyConfig(
            ElementType.BYTES_REF,
            TopNEncoder.UTF8,
            false,
            false
        );
        SharedMinCompetitive strChannel = new SharedMinCompetitive.Supplier(NoopCircuitBreaker.INSTANCE, List.of(keyConfig)).get();
        TopNEncoder encoder = TopNEncoder.UTF8;
        try (BreakingBytesRefBuilder builder = new BreakingBytesRefBuilder(NoopCircuitBreaker.INSTANCE, "bound")) {
            builder.append((byte) 0x01);
            encoder.toSortable(false).encodeBytesRef(new BytesRef("2025-06"), builder);
            strChannel.offer(builder.bytesRefView());
        }
        DynamicThreshold strThreshold = new DynamicThreshold("dt", false, false, strChannel);
        PartitionSortKey strDesc = new PartitionSortKey("dt", DataType.KEYWORD, false, false);
        assertTrue(HivePartitionFolderOrder.isDominated(folder("s3://bucket/data/dt=2025-05"), strDesc, strThreshold, Map.of()));
        assertFalse(HivePartitionFolderOrder.isDominated(folder("s3://bucket/data/dt=2025-06"), strDesc, strThreshold, Map.of()));
        assertFalse(HivePartitionFolderOrder.isDominated(folder("s3://bucket/data/dt=2025-07"), strDesc, strThreshold, Map.of()));
    }

    // -------------------------------------------------------------------------
    // Phase-2 LIST counting + coordinator skip tests
    // -------------------------------------------------------------------------

    private static StorageProvider gateNonTopFolder(
        ListingWalkHarness delegate,
        String topFragment,
        CountDownLatch siblingsStarted,
        CountDownLatch release
    ) {
        return new StorageProvider() {
            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
                return delegate.listObjects(prefix, recursive);
            }

            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) throws IOException {
                return delegate.listChildren(prefix, limit);
            }

            @Override
            public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token)
                throws IOException {
                ListingPage page = delegate.listObjectsPage(dir, namePrefix, recursive, token);
                if (dir.toString().contains(topFragment) == false) {
                    siblingsStarted.countDown();
                    awaitQuietly(release);
                }
                return page;
            }

            @Override
            public boolean listsInKeyOrder() {
                return delegate.listsInKeyOrder();
            }

            @Override
            public boolean supportsDurableContinuation() {
                return delegate.supportsDurableContinuation();
            }

            @Override
            public StorageObject newObject(StoragePath path) {
                return delegate.newObject(path);
            }

            @Override
            public StorageObject newObject(StoragePath path, long length) {
                return delegate.newObject(path, length);
            }

            @Override
            public StorageObject newObject(StoragePath path, long length, java.time.Instant lm) {
                return delegate.newObject(path, length, lm);
            }

            @Override
            public boolean exists(StoragePath path) {
                return delegate.exists(path);
            }

            @Override
            public List<String> supportedSchemes() {
                return delegate.supportedSchemes();
            }

            @Override
            public void close() {}
        };
    }

    public void testUniformLayoutHoldOffSkipsDominated() throws Exception {
        // 10 years x 12 months x 100 files = 12,000 files; LIST_PAGE_SIZE = 1000 => 2 pages per year.
        List<StorageEntry> files = new ArrayList<>(12_000);
        for (int year = 2017; year <= 2026; year++) {
            for (int month = 1; month <= 12; month++) {
                for (int f = 0; f < 100; f++) {
                    files.add(entry(String.format(Locale.ROOT, "s3://bucket/logs/year=%d/month=%02d/part-%03d.parquet", year, month, f)));
                }
            }
        }
        String pattern = "s3://bucket/logs/year=*/month=*/*.parquet";
        PartitionSortKey sortKey = holdSortKey("year", DataType.INTEGER, false, false, 10);
        ListingWalkHarness harness = new ListingWalkHarness(files, ListingWalkHarness.LIST_PAGE_SIZE);
        CountDownLatch siblingsStarted = new CountDownLatch(3);
        CountDownLatch releaseSiblings = new CountDownLatch(1);
        SharedNumericThreshold.Supplier numSupplier = new SharedNumericThreshold.Supplier(false, false);
        SharedNumericThreshold numChannel = numSupplier.get();
        DynamicThreshold threshold = new DynamicThreshold("year", ElementType.LONG, false, false, numChannel);

        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 4).build();
        try (
            StorageProviderRegistry registry = registry(gateNonTopFolder(harness, "year=2026", siblingsStarted, releaseSiblings), settings)
        ) {
            FileSplitProvider provider = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                new DecompressionCodecRegistry(),
                registry,
                stubParquetFormatRegistry(10L),
                settings,
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            SplitDiscoveryContext ctx = pagedParquetContext(pattern, Map.of("year", DataType.INTEGER, "month", DataType.INTEGER))
                .withPartitionSortKey(sortKey);

            PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, page1Future);
            SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);

            // Production hold is off: page 1 returns year=2026 first while concurrency=4 launches 3 siblings with no hold delay.
            assertEquals(1000, page1.splits().size());
            assertTrue(((FileSplit) page1.splits().get(0)).path().toString().contains("/year=2026/"));
            FileSplitProvider.SlotListingCoordinator coord = (FileSplitProvider.SlotListingCoordinator) page1.resume().fanOut();
            assertFalse(coord.isHoldingSpeculativeForPageOne());
            assertTrue("speculative siblings must start without page-1 hold delay", siblingsStarted.await(10, TimeUnit.SECONDS));
            assertEquals(1, harness.listChildrenRequests());

            ExternalSliceQueue queue = new ExternalSliceQueue(
                page1.splits(),
                new ListingContinuation(ctx, page1.resume(), null, page1.planningReservation()),
                0,
                0
            );
            queue.setFolderThresholdSupplier(() -> threshold);
            queue.setRefill((cont, cancelled, listener) -> provider.discoverSplitsAsync(ctx.withResume(cont.resume()), io, listener));
            try {
                // TopN sees page 1 from year=2026 and certifies bound == 2026 before releasing the in-flight siblings.
                numChannel.offer(2026L);
                releaseSiblings.countDown();

                int totalSplits = 0;
                while (true) {
                    ExternalSplit split = queue.nextSplit();
                    if (split == null) {
                        if (queue.needsRefill()) {
                            PlainActionFuture<Void> refill = new PlainActionFuture<>();
                            queue.refill(() -> false).addListener(refill);
                            refill.actionGet(10, TimeUnit.SECONDS);
                            continue;
                        }
                        break;
                    }
                    assertTrue(((FileSplit) split).path().toString().contains("/year=2026/"));
                    totalSplits++;
                }

                // 1,200 splits (only year=2026); hold-off runs 1 listChildren + 2 year=2026 pages + 3 speculative sibling pages = 6 total
                // (vs 21 baseline).
                assertEquals(1200, totalSplits);
                assertEquals(1, harness.listChildrenRequests());
                assertEquals(5, harness.listObjectPages());
                assertFalse(harness.listedPrefixes().stream().anyMatch(p -> p.contains("year=2022")));
                assertFalse(harness.listedPrefixes().stream().anyMatch(p -> p.contains("year=2017")));
            } finally {
                releaseSiblings.countDown();
                queue.close();
            }
        } finally {
            releaseSiblings.countDown();
            terminate(io);
        }
    }

    public void testSkewedLayoutHoldOffSkipsDominated() throws Exception {
        List<StorageEntry> files = new ArrayList<>();
        for (int year = 2017; year <= 2025; year++) {
            for (int f = 0; f < 6000; f++) {
                files.add(entry(String.format(Locale.ROOT, "s3://bucket/logs/year=%d/part-%04d.parquet", year, f)));
            }
        }
        for (int f = 0; f < 5; f++) {
            files.add(entry(String.format(Locale.ROOT, "s3://bucket/logs/year=2026/part-%04d.parquet", f)));
        }
        String pattern = "s3://bucket/logs/year=*/*.parquet";
        PartitionSortKey sortKey = holdSortKey("year", DataType.INTEGER, false, false, 10);
        ListingWalkHarness harness = new ListingWalkHarness(files, ListingWalkHarness.LIST_PAGE_SIZE);
        CountDownLatch siblingsStarted = new CountDownLatch(4);
        CountDownLatch releaseSiblings = new CountDownLatch(1);
        SharedNumericThreshold.Supplier numSupplier = new SharedNumericThreshold.Supplier(false, false);
        SharedNumericThreshold numChannel = numSupplier.get();
        DynamicThreshold threshold = new DynamicThreshold("year", ElementType.LONG, false, false, numChannel);

        ExecutorService io = Executors.newFixedThreadPool(6);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 4).build();
        try (
            StorageProviderRegistry registry = registry(gateNonTopFolder(harness, "year=2026", siblingsStarted, releaseSiblings), settings)
        ) {
            FileSplitProvider provider = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                new DecompressionCodecRegistry(),
                registry,
                stubParquetFormatRegistry(10L),
                settings,
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            SplitDiscoveryContext ctx = pagedParquetContext(pattern, Map.of("year", DataType.INTEGER)).withPartitionSortKey(sortKey);

            PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, page1Future);
            SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);

            assertEquals(5, page1.splits().size());
            FileSplitProvider.SlotListingCoordinator coord = (FileSplitProvider.SlotListingCoordinator) page1.resume().fanOut();
            assertFalse(coord.isHoldingSpeculativeForPageOne());
            assertTrue("speculative siblings must start without page-1 hold delay", siblingsStarted.await(10, TimeUnit.SECONDS));

            ExternalSliceQueue queue = new ExternalSliceQueue(
                page1.splits(),
                new ListingContinuation(ctx, page1.resume(), null, page1.planningReservation()),
                0,
                0
            );
            queue.setFolderThresholdSupplier(() -> threshold);
            queue.setRefill((cont, cancelled, listener) -> provider.discoverSplitsAsync(ctx.withResume(cont.resume()), io, listener));
            try {
                numChannel.offer(2026L);
                releaseSiblings.countDown();
                int totalSplits = 0;
                while (true) {
                    ExternalSplit split = queue.nextSplit();
                    if (split == null) {
                        if (queue.needsRefill()) {
                            PlainActionFuture<Void> refill = new PlainActionFuture<>();
                            queue.refill(() -> false).addListener(refill);
                            refill.actionGet(10, TimeUnit.SECONDS);
                            continue;
                        }
                        break;
                    }
                    totalSplits++;
                }
                // Hold-off runs 1 listChildren + 1 year=2026 page + 4 speculative sibling pages (window advances past 2026 EOF) = 6 total
                // (vs 56 baseline).
                assertEquals(5, totalSplits);
                assertEquals(1, harness.listChildrenRequests());
                assertEquals(5, harness.listObjectPages());
                assertFalse(harness.listedPrefixes().stream().anyMatch(p -> p.contains("year=2021")));
            } finally {
                releaseSiblings.countDown();
                queue.close();
            }
        } finally {
            releaseSiblings.countDown();
            terminate(io);
        }
    }

    public void testTieKeptAndNullFolderAfterDominatedSlotsStillListed() throws Exception {
        // Hold is disabled in production; give year=2026 two pages and gate year=2025 with concurrency=2
        // so nextEmitSlot stays on year=2026 while bound=2025 is certified before year=2024 starts.
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=2024/a.parquet"),
            entry("s3://bucket/logs/year=2025/b.parquet"),
            entry("s3://bucket/logs/year=2026/c1.parquet"),
            entry("s3://bucket/logs/year=2026/c2.parquet"),
            entry("s3://bucket/logs/year=" + HivePartitionDetector.HIVE_DEFAULT_PARTITION + "/d.parquet")
        );
        String pattern = "s3://bucket/logs/year=*/*.parquet";
        PartitionSortKey sortKey = holdSortKey("year", DataType.INTEGER, false, false, 10);
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        CountDownLatch year2025Started = new CountDownLatch(1);
        CountDownLatch releaseYear2025 = new CountDownLatch(1);
        harness.setDelayListObjectsContaining("year=2025");
        harness.setListObjectsDelayNanos(() -> {
            year2025Started.countDown();
            awaitQuietly(releaseYear2025);
            return 0L;
        });
        SharedNumericThreshold.Supplier numSupplier = new SharedNumericThreshold.Supplier(false, false);
        SharedNumericThreshold numChannel = numSupplier.get();
        DynamicThreshold threshold = new DynamicThreshold("year", ElementType.LONG, false, false, numChannel);

        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                new DecompressionCodecRegistry(),
                registry,
                stubParquetFormatRegistry(10L),
                settings,
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            SplitDiscoveryContext ctx = pagedParquetContext(pattern, Map.of("year", DataType.INTEGER)).withPartitionSortKey(sortKey);

            PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, page1Future);
            SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);

            FileSplitProvider.SlotListingCoordinator coord = (FileSplitProvider.SlotListingCoordinator) page1.resume().fanOut();
            assertFalse(coord.isHoldingSpeculativeForPageOne());
            assertTrue("year=2025 must start speculatively without page-1 hold delay", year2025Started.await(10, TimeUnit.SECONDS));

            ExternalSliceQueue queue = new ExternalSliceQueue(
                page1.splits(),
                new ListingContinuation(ctx, page1.resume(), null, page1.planningReservation()),
                0,
                0
            );
            queue.setFolderThresholdSupplier(() -> threshold);
            queue.setRefill((cont, cancelled, listener) -> provider.discoverSplitsAsync(ctx.withResume(cont.resume()), io, listener));
            try {
                // Bound == 2025: year=2025 (tie) must stay, year=2024 must be skipped, NULL (after 2024) must still be listed!
                numChannel.offer(2025L);
                releaseYear2025.countDown();
                List<String> seen = new ArrayList<>();
                while (true) {
                    ExternalSplit split = queue.nextSplit();
                    if (split == null) {
                        if (queue.needsRefill()) {
                            PlainActionFuture<Void> refill = new PlainActionFuture<>();
                            queue.refill(() -> false).addListener(refill);
                            refill.actionGet(10, TimeUnit.SECONDS);
                            continue;
                        }
                        break;
                    }
                    seen.add(((FileSplit) split).path().toString());
                }
                assertEquals(
                    List.of(
                        "s3://bucket/logs/year=2026/c1.parquet",
                        "s3://bucket/logs/year=2026/c2.parquet",
                        "s3://bucket/logs/year=2025/b.parquet",
                        "s3://bucket/logs/year=__HIVE_DEFAULT_PARTITION__/d.parquet"
                    ),
                    seen
                );
                assertFalse(harness.listedPrefixes().stream().anyMatch(p -> p.contains("year=2024")));
            } finally {
                releaseYear2025.countDown();
                queue.close();
            }
        } finally {
            releaseYear2025.countDown();
            terminate(io);
        }
    }

    public void testNoBoundRunsFullLookAheadFromPageOne() throws Exception {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=2024/a.parquet"),
            entry("s3://bucket/logs/year=2025/b.parquet"),
            entry("s3://bucket/logs/year=2026/c.parquet")
        );
        String pattern = "s3://bucket/logs/year=*/*.parquet";
        PartitionSortKey sortKey = holdSortKey("year", DataType.INTEGER, false, false, 10);
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        CountDownLatch year2025Started = new CountDownLatch(1);
        CountDownLatch releaseYear2025 = new CountDownLatch(1);
        harness.setDelayListObjectsContaining("year=2025");
        harness.setListObjectsDelayNanos(() -> {
            year2025Started.countDown();
            awaitQuietly(releaseYear2025);
            return 0L;
        });

        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                new DecompressionCodecRegistry(),
                registry,
                stubParquetFormatRegistry(10L),
                settings,
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            SplitDiscoveryContext ctx = pagedParquetContext(pattern, Map.of("year", DataType.INTEGER)).withPartitionSortKey(sortKey);

            PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, page1Future);
            SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);

            // Production hold is off: speculative look-ahead starts during page 1 with no delay.
            FileSplitProvider.SlotListingCoordinator coord = (FileSplitProvider.SlotListingCoordinator) page1.resume().fanOut();
            assertFalse(coord.isHoldingSpeculativeForPageOne());
            assertTrue("year=2025 must start during page 1 when hold is off", year2025Started.await(10, TimeUnit.SECONDS));

            // Request page 2 with NO bound certified -> concurrency=2 look-ahead lists year=2024 speculatively.
            PlainActionFuture<SplitDiscoveryResult> page2Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx.withResume(page1.resume()), io, page2Future);
            releaseYear2025.countDown();
            assertBusy(() -> assertTrue(harness.listedPrefixes().stream().anyMatch(p -> p.contains("year=2024"))));

            SplitDiscoveryResult page2 = page2Future.actionGet(10, TimeUnit.SECONDS);
            assertTrue(((FileSplit) page2.splits().get(0)).path().toString().contains("year=2025"));
            Releasables.close(page1.resume().fanOut());
        } finally {
            releaseYear2025.countDown();
            terminate(io);
        }
    }

    public void testGateAPlanShapeWhitelistAndNonReset() {
        Attribute year = fieldAttr("year", DataType.INTEGER);
        Attribute id = fieldAttr("id", DataType.LONG);
        Attribute k = fieldAttr("k", DataType.LONG);
        SourceMetadata meta = new SimpleSourceMetadata(List.of(), "parquet", "s3://bucket/logs/year=*/*.parquet");
        FileList hiveFileList = GlobExpander.fileListOf(
            List.of(entry("s3://bucket/logs/year=2026/a.parquet")),
            "s3://bucket/logs/year=*/*.parquet"
        );
        ExternalRelation rel = new ExternalRelation(
            SRC,
            "s3://bucket/logs/year=*/*.parquet",
            meta,
            List.of(year, id),
            hiveFileList,
            Map.of()
        );
        List<Order> yearDesc = List.of(new Order(SRC, year, Order.OrderDirection.DESC, Order.NullsPosition.LAST));

        // Eligible: TopN -> Project -> Eval -> OrderBy -> ExternalRelation
        TopN eligible = new TopN(
            SRC,
            new Project(
                SRC,
                new Eval(
                    SRC,
                    new OrderBy(SRC, rel, List.of(new Order(SRC, id, Order.OrderDirection.ASC, Order.NullsPosition.LAST))),
                    List.of(new org.elasticsearch.xpack.esql.core.expression.Alias(SRC, "k", id))
                ),
                List.of(year, id, k)
            ),
            yearDesc,
            new Literal(SRC, 10, DataType.INTEGER),
            false
        );
        SplitDiscoveryPhase.LeadingSortCandidate eligibleCand = SplitDiscoveryPhase.guardedRelations(eligible).getFirst().leadingSort();
        assertNotNull(eligibleCand);
        assertTrue(eligibleCand.holdEligible());
        assertEquals(10, eligibleCand.holdLimit());

        // Rejected: non-literal or non-positive LIMIT keeps no hold eligibility
        TopN zeroLimit = new TopN(SRC, rel, yearDesc, new Literal(SRC, 0, DataType.INTEGER), false);
        SplitDiscoveryPhase.LeadingSortCandidate zeroCand = SplitDiscoveryPhase.guardedRelations(zeroLimit).getFirst().leadingSort();
        assertNotNull(zeroCand);
        assertFalse(zeroCand.holdEligible());

        // Rejected: Filter (even partition-only or WHERE after EVAL) strips hold eligibility while keeping best-first.
        TopN withPartFilter = new TopN(
            SRC,
            new Filter(SRC, rel, new GreaterThanOrEqual(SRC, year, new Literal(SRC, 2024, DataType.INTEGER))),
            yearDesc,
            new Literal(SRC, 10, DataType.INTEGER),
            false
        );
        SplitDiscoveryPhase.LeadingSortCandidate partFilterCand = SplitDiscoveryPhase.guardedRelations(withPartFilter)
            .getFirst()
            .leadingSort();
        assertNotNull(partFilterCand);
        assertFalse(partFilterCand.holdEligible());
        assertEquals(FormatReader.NO_LIMIT, partFilterCand.holdLimit());

        TopN whereAfterEval = new TopN(
            SRC,
            new Filter(SRC, new Eval(SRC, rel, List.of(new Alias(SRC, "k", id))), new Equals(SRC, k, new Literal(SRC, -1L, DataType.LONG))),
            yearDesc,
            new Literal(SRC, 10, DataType.INTEGER),
            false
        );
        SplitDiscoveryPhase.LeadingSortCandidate whereAfterEvalCand = SplitDiscoveryPhase.guardedRelations(whereAfterEval)
            .getFirst()
            .leadingSort();
        assertNotNull(whereAfterEvalCand);
        assertFalse(whereAfterEvalCand.holdEligible());
        assertEquals(FormatReader.NO_LIMIT, whereAfterEvalCand.holdLimit());

        // Non-reset invariant: withoutHold() cannot be flipped back to true by outer ProjectExec / EvalExec / ExchangeExec
        SplitDiscoveryPhase.LeadingSortCandidate stripped = eligibleCand.withoutHold();
        assertFalse(stripped.holdEligible());
        assertEquals(FormatReader.NO_LIMIT, stripped.holdLimit());
    }

    public void testGateARejectsCsvAndLeadingFileAndNullFirstAndNonFailFast() throws Exception {
        // 1. CSV (non-RangeAwareFormatReader) with holdEligible=true still gets raw hold == false from construction.
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=2024/a.csv"),
            entry("s3://bucket/logs/year=2025/b.csv"),
            entry("s3://bucket/logs/year=2026/c.csv")
        );
        String csvPattern = "s3://bucket/logs/year=*/*.csv";
        PartitionSortKey holdKey = holdSortKey("year", DataType.INTEGER, false, false, 10);
        ListingWalkHarness csvHarness = new ListingWalkHarness(files, 1);
        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        try (StorageProviderRegistry registry = registry(csvHarness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                new DecompressionCodecRegistry(),
                registry,
                stubParquetFormatRegistry(10L),
                settings,
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            SplitDiscoveryContext csvCtx = pagedHiveContext(csvPattern, Map.of("year", DataType.INTEGER)).withPartitionSortKey(holdKey);
            PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(csvCtx, io, page1Future);
            SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);
            FileSplitProvider.SlotListingCoordinator coord = (FileSplitProvider.SlotListingCoordinator) page1.resume().fanOut();
            assertFalse(coord.isHoldingSpeculativeForPageOne());
            Releasables.close(coord);
        }

        // 2. evaluateGateA unit checks: leading File, NULLS FIRST, __HIVE_DEFAULT_PARTITION__, UNSIGNED_LONG,
        // non-FAIL_FAST, filterHints, filePruningHints, filteredLimit.
        try (StorageProviderRegistry registry = registry(csvHarness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                new DecompressionCodecRegistry(),
                registry,
                stubParquetFormatRegistry(10L),
                settings,
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            PartitionConfig pc = PartitionConfig.fromConfig(PARQUET_FFW);
            String pqPattern = "s3://bucket/logs/year=*/*.parquet";
            SplitDiscoveryContext pqCtx = pagedParquetContext(pqPattern, Map.of("year", DataType.INTEGER));
            List<GlobExpander.Slot> goodSlots = List.of(folder("s3://bucket/logs/year=2026"));

            assertTrue(provider.evaluateGateA(pqCtx, holdKey, goodSlots, pc, null, pqPattern));
            // ES|QL SORT year DESC defaults to NULLS FIRST: safe when every folder is non-null typed,
            // rejected when any folder is __HIVE_DEFAULT_PARTITION__ / unparseable.
            PartitionSortKey nullsFirstKey = holdSortKey("year", DataType.INTEGER, false, true, 10);
            assertTrue(provider.evaluateGateA(pqCtx, nullsFirstKey, goodSlots, pc, null, pqPattern));
            assertFalse(
                provider.evaluateGateA(
                    pqCtx,
                    nullsFirstKey,
                    List.of(
                        folder("s3://bucket/logs/year=2026"),
                        folder("s3://bucket/logs/year=" + HivePartitionDetector.HIVE_DEFAULT_PARTITION)
                    ),
                    pc,
                    null,
                    pqPattern
                )
            );
            assertFalse(
                provider.evaluateGateA(pqCtx, holdSortKey("year", DataType.UNSIGNED_LONG, false, false, 10), goodSlots, pc, null, pqPattern)
            );
            assertFalse(
                provider.evaluateGateA(
                    pqCtx,
                    holdKey,
                    List.of(folder("s3://bucket/logs/year=" + HivePartitionDetector.HIVE_DEFAULT_PARTITION)),
                    pc,
                    null,
                    pqPattern
                )
            );
            assertFalse(
                provider.evaluateGateA(
                    pqCtx,
                    holdKey,
                    List.of(new GlobExpander.Slot.File(entry("s3://bucket/logs/root.parquet"))),
                    pc,
                    null,
                    pqPattern
                )
            );
            SplitDiscoveryContext filteredLimitCtx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "parquet", pqPattern),
                FileList.EMPTY,
                Map.of(),
                PARQUET_FFW,
                new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of()),
                List.of(),
                ExternalSchema.EMPTY,
                null,
                SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                () -> false,
                null,
                Set.of(),
                Set.of(),
                10,
                PlanningMemory.NONE,
                1,
                TransportVersion.current(),
                true,
                null,
                true,
                true,
                List.of(),
                true,
                null
            );
            assertFalse(provider.evaluateGateA(filteredLimitCtx, holdKey, goodSlots, pc, null, pqPattern));

            // Partition-only filter hint must still be rejected by Gate A.
            Attribute year = fieldAttr("year", DataType.INTEGER);
            SplitDiscoveryContext withHint = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "parquet", pqPattern),
                FileList.EMPTY,
                PARQUET_FFW,
                new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of()),
                List.of(new GreaterThanOrEqual(SRC, year, new Literal(SRC, 2024, DataType.INTEGER)))
            );
            assertFalse(provider.evaluateGateA(withHint, holdKey, goodSlots, pc, null, pqPattern));

            // Non-FAIL_FAST error policy rejected.
            Map<String, Object> skipConfig = Map.of("format", "parquet", "schema_resolution", "first_file_wins", "error_mode", "skip_row");
            SplitDiscoveryContext skipCtx = new SplitDiscoveryContext(
                new SimpleSourceMetadata(List.of(), "parquet", pqPattern),
                FileList.EMPTY,
                skipConfig,
                new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of()),
                List.of()
            );
            assertFalse(provider.evaluateGateA(skipCtx, holdKey, goodSlots, PartitionConfig.fromConfig(skipConfig), null, pqPattern));
        } finally {
            terminate(io);
        }
    }

    public void testGateBExactNonOverlappingRowCounts() {
        StoragePath p1 = StoragePath.of("s3://bucket/logs/year=2026/a.parquet");
        StoragePath p2 = StoragePath.of("s3://bucket/logs/year=2026/b.parquet");
        SplitStats s5 = SplitStats.of(Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 5L));
        SplitStats s6 = SplitStats.of(Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 6L));
        SplitStats sMax = SplitStats.of(Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, Long.MAX_VALUE));

        FileSplit f1Five = FileSplit.withSplitStats("parquet", p1, 0, 100, "parquet", Map.of(), Map.of(), null, s5);
        FileSplit f2Six = FileSplit.withSplitStats("parquet", p2, 0, 100, "parquet", Map.of(), Map.of(), null, s6);
        FileSplit f1Null = FileSplit.withSplitStats("parquet", p1, 0, 100, "parquet", Map.of(), Map.of(), null, null);
        FileSplit f1Max = FileSplit.withSplitStats("parquet", p1, 0, 100, "parquet", Map.of(), Map.of(), null, sMax);

        assertFalse(FileSplitProvider.hasSufficientPageOneRows(List.of(), 10));
        assertFalse(FileSplitProvider.hasSufficientPageOneRows(List.of(f1Five), 10));
        assertTrue(FileSplitProvider.hasSufficientPageOneRows(List.of(f1Five, f2Six), 10));
        assertTrue(FileSplitProvider.hasSufficientPageOneRows(List.of(f1Five, f2Six), 11));
        assertFalse(FileSplitProvider.hasSufficientPageOneRows(List.of(f1Five, f2Six), 12));
        // Duplicate non-range FileSplit.path() must fail closed (avoid double-counting whole-file footers).
        assertFalse(FileSplitProvider.hasSufficientPageOneRows(List.of(f1Five, f1Five), 10));
        // Non-overlapping RANGE_SPLIT_KEY splits for the same file sum safely; overlapping or mixed fail closed.
        Map<String, Object> rangeCfg = Map.of(FileSplitProvider.RANGE_SPLIT_KEY, "true");
        FileSplit r1 = FileSplit.withSplitStats("parquet", p1, 0, 50, "parquet", rangeCfg, Map.of(), null, s5);
        FileSplit r2 = FileSplit.withSplitStats("parquet", p1, 50, 50, "parquet", rangeCfg, Map.of(), null, s6);
        FileSplit rOverlap = FileSplit.withSplitStats("parquet", p1, 40, 50, "parquet", rangeCfg, Map.of(), null, s6);
        FileSplit rZeroLen = FileSplit.withSplitStats("parquet", p1, 100, 0, "parquet", rangeCfg, Map.of(), null, s6);
        assertTrue(FileSplitProvider.hasSufficientPageOneRows(List.of(r1, r2), 10));
        assertTrue(FileSplitProvider.hasSufficientPageOneRows(List.of(r1, r2), 11));
        assertFalse(FileSplitProvider.hasSufficientPageOneRows(List.of(r1, r2), 12));
        assertFalse(FileSplitProvider.hasSufficientPageOneRows(List.of(r1, rOverlap), 10));
        assertFalse(FileSplitProvider.hasSufficientPageOneRows(List.of(r1, rZeroLen), 10));
        assertFalse(FileSplitProvider.hasSufficientPageOneRows(List.of(f1Five, r2), 10));
        assertFalse(FileSplitProvider.hasSufficientPageOneRows(List.of(r1, f1Five), 10));
        // Missing row count must fail closed.
        assertFalse(FileSplitProvider.hasSufficientPageOneRows(List.of(f1Null), 1));
        // Saturating sum / no overflow.
        assertTrue(FileSplitProvider.hasSufficientPageOneRows(List.of(f1Max, f2Six), 10));
        // Non-FileSplit (composite/other) must fail closed.
        ExternalSplit other = new ExternalSplit() {
            @Override
            public String sourceType() {
                return "composite";
            }

            @Override
            public String getWriteableName() {
                return "composite";
            }

            @Override
            public void writeTo(StreamOutput out) {}
        };
        assertFalse(FileSplitProvider.hasSufficientPageOneRows(List.of(other), 1));
    }

    public void testGateBReleasesHoldImmediatelyWhenPageOneInsufficient() throws Exception {
        // Production disables the page-1 hold (FileSplitProvider#startPagedOrFanOut) and dispatchCoordinatorPageOne is private,
        // so construct SlotListingCoordinator directly with hold=true to keep the dormant Gate B release path tested.
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=2024/a.parquet"),
            entry("s3://bucket/logs/year=2025/b.parquet"),
            entry("s3://bucket/logs/year=2026/c.parquet")
        );
        String pattern = "s3://bucket/logs/year=*/*.parquet";
        PartitionSortKey sortKey = holdSortKey("year", DataType.INTEGER, false, false, 10);
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        CountDownLatch year2025Started = new CountDownLatch(1);
        harness.setDelayListObjectsContaining("year=2025");
        harness.setListObjectsDelayNanos(() -> {
            year2025Started.countDown();
            return 0L;
        });

        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                new DecompressionCodecRegistry(),
                registry,
                stubParquetFormatRegistry(3L),
                settings,
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            List<GlobExpander.Slot> slots = List.of(
                folder("s3://bucket/logs/year=2026"),
                folder("s3://bucket/logs/year=2025"),
                folder("s3://bucket/logs/year=2024")
            );
            FileSplitProvider.SlotListingCoordinator coord = new FileSplitProvider.SlotListingCoordinator(
                provider,
                pattern,
                StoragePath.of("s3://bucket/logs/"),
                "year=*/*.parquet",
                PARQUET_FFW,
                new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of()),
                null,
                PartitionConfig.fromConfig(PARQUET_FFW),
                ExclusionConfig.fromConfig(PARQUET_FFW).compile(),
                slots,
                () -> {},
                new AtomicInteger(),
                2,
                true,
                sortKey,
                true
            );
            try {
                SharedNumericThreshold.Supplier numSupplier = new SharedNumericThreshold.Supplier(false, false);
                DynamicThreshold threshold = new DynamicThreshold("year", ElementType.LONG, false, false, numSupplier.get());
                coord.setThresholdSupplier(() -> threshold);
                SplitDiscoveryContext ctx = pagedParquetContext(pattern, Map.of("year", DataType.INTEGER)).withPartitionSortKey(sortKey);

                PlainActionFuture<FileSplitProvider.ListedPage> page1Future = new PlainActionFuture<>();
                coord.nextPage(0, null, ctx, io, null, null, ActionListener.wrap(page1Future::onResponse, page1Future::onFailure));
                FileSplitProvider.ListedPage page1 = page1Future.actionGet(10, TimeUnit.SECONDS);
                assertNotNull(page1.nextResume());
                // Before Gate B releases, the hold is genuinely active and sibling year=2025 has not been dispatched.
                assertTrue("direct hold=true coordinator must hold sibling LISTs after page 1", coord.isHoldingSpeculativeForPageOne());
                assertEquals(1L, year2025Started.getCount());

                // Planned page-1 split has only 3 rows (< holdLimit=10), so Gate B releases the hold immediately.
                FileSplit threeRowSplit = FileSplit.withSplitStats(
                    "parquet",
                    StoragePath.of("s3://bucket/logs/year=2026/c.parquet"),
                    0,
                    100,
                    "parquet",
                    Map.of(),
                    Map.of(),
                    null,
                    SplitStats.of(Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 3L))
                );
                assertFalse(FileSplitProvider.hasSufficientPageOneRows(List.of(threeRowSplit), sortKey.holdLimit()));
                coord.releasePageOneHold();
                assertFalse("Gate B must release hold immediately when page-1 rows < limit", coord.isHoldingSpeculativeForPageOne());
                assertTrue("releasing hold must immediately dispatch sibling year=2025", year2025Started.await(10, TimeUnit.SECONDS));
            } finally {
                Releasables.close(coord);
            }
        } finally {
            terminate(io);
        }
    }

    public void testNonPartitionFilterReleasesPageOneHoldAndKeepsDescOrderAndBoundSkip() throws Exception {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=2023/a.csv"),
            entry("s3://bucket/logs/year=2024/b.csv"),
            entry("s3://bucket/logs/year=2025/c.csv"),
            entry("s3://bucket/logs/year=2026/d.csv")
        );
        String pattern = "s3://bucket/logs/year=*/*.csv";
        Attribute id = fieldAttr("id", DataType.LONG);
        PartitionSortKey sortKey = new PartitionSortKey("year", DataType.INTEGER, false, false);
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        CountDownLatch year2025Started = new CountDownLatch(1);
        CountDownLatch releaseSpeculative = new CountDownLatch(1);
        harness.setDelayListObjectsContaining("year=2025");
        harness.setDelayListObjectsContaining("year=2024");
        harness.setListObjectsDelayNanos(() -> {
            year2025Started.countDown();
            awaitQuietly(releaseSpeculative);
            return 0L;
        });

        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            PartitionMetadata partMeta = new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of());
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                meta,
                FileList.EMPTY,
                FFW,
                partMeta,
                List.of(new Equals(SRC, id, new Literal(SRC, -1L, DataType.LONG)))
            ).withPagedListing(true).withReducingScan(true).withLive(() -> false, PlanningMemory.NONE).withPartitionSortKey(sortKey);

            PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, page1Future);
            SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);

            // DESC folder order is kept.
            assertTrue(((FileSplit) page1.splits().get(0)).path().toString().contains("year=2026"));

            // Hold is released immediately on page 1 so year=2025 lists in parallel with concurrency=2.
            FileSplitProvider.SlotListingCoordinator coord = (FileSplitProvider.SlotListingCoordinator) page1.resume().fanOut();
            assertFalse(coord.isHoldingSpeculativeForPageOne());
            assertTrue(year2025Started.await(10, TimeUnit.SECONDS));

            // Bound skipping still works when TopN later certifies bound=2026.
            SharedNumericThreshold.Supplier numSupplier = new SharedNumericThreshold.Supplier(false, false);
            SharedNumericThreshold numChannel = numSupplier.get();
            numChannel.offer(2026L);
            DynamicThreshold threshold = new DynamicThreshold("year", ElementType.LONG, false, false, numChannel);
            coord.setThresholdSupplier(() -> threshold);

            releaseSpeculative.countDown();
            PlainActionFuture<SplitDiscoveryResult> page2Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx.withResume(page1.resume()), io, page2Future);
            SplitDiscoveryResult page2 = page2Future.actionGet(10, TimeUnit.SECONDS);
            assertTrue(page2.splits().isEmpty());
            assertNull(page2.resume());

            assertFalse(harness.listedPrefixes().stream().anyMatch(p -> p.contains("year=2023")));
            Releasables.close(coord);
        } finally {
            terminate(io);
        }
    }

    public void testKickPrefetchNotSuppressedWhenHoldIsOff() throws Exception {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=2024/a.csv"),
            entry("s3://bucket/logs/year=2025/b.csv"),
            entry("s3://bucket/logs/year=2026/c.csv")
        );
        String pattern = "s3://bucket/logs/year=*/*.csv";
        Attribute id = fieldAttr("id", DataType.LONG);
        PartitionSortKey sortKey = new PartitionSortKey("year", DataType.INTEGER, false, false);
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            PartitionMetadata partMeta = new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of());
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                meta,
                FileList.EMPTY,
                FFW,
                partMeta,
                List.of(new Equals(SRC, id, new Literal(SRC, -1L, DataType.LONG)))
            ).withPagedListing(true).withReducingScan(true).withLive(() -> false, PlanningMemory.NONE).withPartitionSortKey(sortKey);

            PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, page1Future);
            SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);

            FileSplitProvider.SlotListingCoordinator coord = (FileSplitProvider.SlotListingCoordinator) page1.resume().fanOut();
            SharedNumericThreshold.Supplier numSupplier = new SharedNumericThreshold.Supplier(false, false);
            DynamicThreshold threshold = new DynamicThreshold("year", ElementType.LONG, false, false, numSupplier.get());

            ExternalSliceQueue queue = new ExternalSliceQueue(
                page1.splits(),
                new ListingContinuation(ctx, page1.resume(), null, page1.planningReservation()),
                1,
                10
            );
            CountDownLatch prefetchStarted = new CountDownLatch(1);
            queue.setFolderThresholdSupplier(() -> threshold);
            queue.setPrefetch((cont, cancelled, listener) -> {
                prefetchStarted.countDown();
                listener.onResponse(new ExternalSliceQueue.PrefetchedPage(FileList.EMPTY, null, List.of(), null, null, null, null));
            });
            try {
                assertTrue(coord.hasFolderThreshold());
                assertFalse(coord.isHoldingSpeculativeForPageOne());
                queue.kickPrefetch();
                assertTrue("kickPrefetch must start on BASE schedule when hold is off", prefetchStarted.await(10, TimeUnit.SECONDS));
            } finally {
                queue.close();
            }
        } finally {
            terminate(io);
        }
    }

    public void testLowWaterRefillNotSuppressedWhenHoldIsOff() throws Exception {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=2025/b.csv"),
            entry("s3://bucket/logs/year=2026/c1.csv"),
            entry("s3://bucket/logs/year=2026/c2.csv")
        );
        String pattern = "s3://bucket/logs/year=*/*.csv";
        Attribute id = fieldAttr("id", DataType.LONG);
        PartitionSortKey sortKey = new PartitionSortKey("year", DataType.INTEGER, false, false);
        ListingWalkHarness harness = new ListingWalkHarness(files, 2);
        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            PartitionMetadata partMeta = new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of());
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                meta,
                FileList.EMPTY,
                FFW,
                partMeta,
                List.of(new Equals(SRC, id, new Literal(SRC, -1L, DataType.LONG)))
            ).withPagedListing(true).withReducingScan(true).withLive(() -> false, PlanningMemory.NONE).withPartitionSortKey(sortKey);

            PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, page1Future);
            SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);
            assertEquals(2, page1.splits().size());

            FileSplitProvider.SlotListingCoordinator coord = (FileSplitProvider.SlotListingCoordinator) page1.resume().fanOut();
            SharedNumericThreshold.Supplier numSupplier = new SharedNumericThreshold.Supplier(false, false);
            DynamicThreshold threshold = new DynamicThreshold("year", ElementType.LONG, false, false, numSupplier.get());

            ExternalSliceQueue queue = new ExternalSliceQueue(
                page1.splits(),
                new ListingContinuation(ctx, page1.resume(), null, page1.planningReservation()),
                10,
                10
            );
            CountDownLatch refillStarted = new CountDownLatch(1);
            queue.setFolderThresholdSupplier(() -> threshold);
            queue.setRefill((cont, cancelled, listener) -> {
                refillStarted.countDown();
                listener.onResponse(SplitDiscoveryResult.of(List.of()));
            });
            try {
                assertTrue(coord.hasFolderThreshold());
                assertFalse(coord.isHoldingSpeculativeForPageOne());
                // Nonempty claim leaves 1 split in the queue while below lowWater=10: must trigger prefetch like BASE.
                assertNotNull(queue.nextSplit());
                assertTrue("low-water refill must fire on nonempty claim when hold is off", refillStarted.await(10, TimeUnit.SECONDS));
            } finally {
                queue.close();
            }
        } finally {
            terminate(io);
        }
    }

    public void testKickPrefetchStillPausedWhileHoldingPageOne() throws Exception {
        // Production disables hold, so construct SlotListingCoordinator directly with hold=true
        // to keep covering the paused kickPrefetch mechanism while it remains in the codebase.
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=2024/a.parquet"),
            entry("s3://bucket/logs/year=2025/b.parquet"),
            entry("s3://bucket/logs/year=2026/c.parquet")
        );
        String pattern = "s3://bucket/logs/year=*/*.parquet";
        PartitionSortKey sortKey = holdSortKey("year", DataType.INTEGER, false, false, 10);
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                new DecompressionCodecRegistry(),
                registry,
                stubParquetFormatRegistry(10L),
                settings,
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            List<GlobExpander.Slot> slots = List.of(
                folder("s3://bucket/logs/year=2026"),
                folder("s3://bucket/logs/year=2025"),
                folder("s3://bucket/logs/year=2024")
            );
            FileSplitProvider.SlotListingCoordinator coord = new FileSplitProvider.SlotListingCoordinator(
                provider,
                pattern,
                StoragePath.of("s3://bucket/logs/"),
                "year=*/*.parquet",
                PARQUET_FFW,
                new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of()),
                null,
                PartitionConfig.fromConfig(PARQUET_FFW),
                ExclusionConfig.fromConfig(PARQUET_FFW).compile(),
                slots,
                () -> {},
                new AtomicInteger(),
                2,
                true,
                sortKey,
                true
            );
            SplitDiscoveryContext ctx = pagedParquetContext(pattern, Map.of("year", DataType.INTEGER)).withPartitionSortKey(sortKey);
            SharedNumericThreshold.Supplier numSupplier = new SharedNumericThreshold.Supplier(false, false);
            DynamicThreshold threshold = new DynamicThreshold("year", ElementType.LONG, false, false, numSupplier.get());
            ListingResume resume = new ListingResume(null, 1L, 1L, 1, coord);

            ExternalSliceQueue queue = new ExternalSliceQueue(List.of(), new ListingContinuation(ctx, resume, null, () -> {}), 1, 10);
            AtomicInteger prefetchCalls = new AtomicInteger();
            queue.setFolderThresholdSupplier(() -> threshold);
            queue.setPrefetch((cont, cancelled, listener) -> {
                prefetchCalls.incrementAndGet();
                listener.onResponse(new ExternalSliceQueue.PrefetchedPage(FileList.EMPTY, null, List.of(), null, null, null, null));
            });
            try {
                assertTrue(coord.isHoldingSpeculativeForPageOne());
                queue.kickPrefetch();
                assertEquals("kickPrefetch must stay paused while page-1 hold is active", 0, prefetchCalls.get());
            } finally {
                queue.close();
                Releasables.close(coord);
            }
        }
    }

    public void testPartitionOnlyFilterReleasesPageOneHold() throws Exception {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=2024/a.parquet"),
            entry("s3://bucket/logs/year=2025/b.parquet"),
            entry("s3://bucket/logs/year=2026/c.parquet")
        );
        String pattern = "s3://bucket/logs/year=*/*.parquet";
        Attribute year = fieldAttr("year", DataType.INTEGER);
        PartitionSortKey sortKey = holdSortKey("year", DataType.INTEGER, false, false, 10);
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);

        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                new DecompressionCodecRegistry(),
                registry,
                stubParquetFormatRegistry(10L),
                settings,
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "parquet", pattern);
            PartitionMetadata partMeta = new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of());
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                meta,
                truncatedParquetListing(pattern),
                PARQUET_FFW,
                partMeta,
                // Partition-only predicate that is not extracted as a listing hint; Gate A still rejects every Filter.
                List.of(new Equals(SRC, year, year))
            ).withPagedListing(true).withReducingScan(true).withLive(() -> false, PlanningMemory.NONE).withPartitionSortKey(sortKey);

            PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, page1Future);
            SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);

            assertFalse(page1.splits().isEmpty());
            assertTrue(((FileSplit) page1.splits().get(0)).path().toString().contains("year=2026"));
            FileSplitProvider.SlotListingCoordinator coord = (FileSplitProvider.SlotListingCoordinator) page1.resume().fanOut();
            assertFalse(coord.isHoldingSpeculativeForPageOne());
            Releasables.close(coord);
        } finally {
            terminate(io);
        }
    }

    public void testTemplateLayoutBestFirstOrdersAndSkips() throws Exception {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/2/01/01/a.parquet"),
            entry("s3://bucket/logs/9/01/01/b.parquet"),
            entry("s3://bucket/logs/10/01/01/c.parquet"),
            entry("s3://bucket/logs/11/01/01/d.parquet")
        );
        String pattern = "s3://bucket/logs/*/*/*/*.parquet";
        Map<String, Object> templateConfig = Map.of(
            "format",
            "parquet",
            "schema_resolution",
            "first_file_wins",
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            "template",
            PartitionConfig.CONFIG_PARTITIONING_PATH,
            "{year}/{month}/{day}"
        );
        PartitionSortKey sortKey = holdSortKey("year", DataType.INTEGER, false, false, 10);
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        CountDownLatch siblingStarted = new CountDownLatch(1);
        CountDownLatch releaseSibling = new CountDownLatch(1);
        harness.setDelayListObjectsContaining("/10/");
        harness.setListObjectsDelayNanos(() -> {
            siblingStarted.countDown();
            awaitQuietly(releaseSibling);
            return 0L;
        });
        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                new DecompressionCodecRegistry(),
                registry,
                stubParquetFormatRegistry(10L),
                settings,
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "parquet", pattern);
            PartitionMetadata templateMeta = new PartitionMetadata(
                Map.of("year", DataType.INTEGER, "month", DataType.INTEGER, "day", DataType.INTEGER),
                Map.of()
            ).withTemplateDepth(4);
            SplitDiscoveryContext ctx = new SplitDiscoveryContext(
                meta,
                truncatedParquetListing(pattern),
                templateConfig,
                templateMeta,
                List.of()
            ).withPagedListing(true).withReducingScan(true).withLive(() -> false, PlanningMemory.NONE).withPartitionSortKey(sortKey);

            PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, page1Future);
            SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);
            // Typed DESC puts 11 before 10 before 9 before 2 (lexicographic would have put 9 first).
            assertTrue(((FileSplit) page1.splits().get(0)).path().toString().contains("/11/01/01/"));

            FileSplitProvider.SlotListingCoordinator coord = (FileSplitProvider.SlotListingCoordinator) page1.resume().fanOut();
            assertFalse(coord.isHoldingSpeculativeForPageOne());
            assertTrue("speculative sibling /10/ must start without page-1 hold delay", siblingStarted.await(10, TimeUnit.SECONDS));

            SharedNumericThreshold.Supplier numSupplier = new SharedNumericThreshold.Supplier(false, false);
            SharedNumericThreshold channel = numSupplier.get();
            DynamicThreshold threshold = new DynamicThreshold("year", ElementType.LONG, false, false, channel);
            coord.setThresholdSupplier(() -> threshold);
            // Certify bound=11: window advanced past 11 EOF so 10 and 9 entered speculatively with hold off; folder 2 must be skipped.
            channel.offer(11L);
            releaseSibling.countDown();

            PlainActionFuture<SplitDiscoveryResult> page2Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx.withResume(page1.resume()), io, page2Future);
            SplitDiscoveryResult page2 = page2Future.actionGet(10, TimeUnit.SECONDS);
            assertTrue(page2.splits().isEmpty());
            assertNull(page2.resume());
            assertEquals(3, harness.listObjectPages());
            assertFalse(harness.listedPrefixes().stream().anyMatch(p -> p.contains("/2/")));
            Releasables.close(coord);
        } finally {
            releaseSibling.countDown();
            terminate(io);
        }
    }

    public void testTemplateManualAndAutoCountedOracle() throws Exception {
        // Mirrors prefixed 2-level TEMPLATE layout: 10 years x 12 months x 20 files = 2,400 files under a 4-segment prefix.
        // Real TemplatePartitionDetector.detect sets templateDepth = 6 (dirOffset=4 + segments.size()=2).
        String base = "s3://bucket/data/a/b/hive/";
        String pattern = base + "*/*/*.parquet";
        List<StorageEntry> files = new ArrayList<>(2400);
        for (int year = 2017; year <= 2026; year++) {
            for (int month = 1; month <= 12; month++) {
                String mm = String.format(Locale.ROOT, "%02d", month);
                for (int f = 0; f < 20; f++) {
                    files.add(entry(base + year + "/" + mm + "/part-" + String.format(Locale.ROOT, "%04d", f) + ".parquet"));
                }
            }
        }
        TemplatePartitionDetector detector = new TemplatePartitionDetector(
            "{year}/{month}",
            Map.of("year", DataType.INTEGER, "month", DataType.INTEGER)
        );
        PartitionMetadata detected = detector.detect(files, msg -> {});
        assertEquals(6, detected.templateDepth());

        StoragePath prefix = StoragePath.of(pattern).patternPrefix();
        String glob = StoragePath.of(pattern).globPart();
        TemplatePartitionDetector.WalkLayout layout = TemplatePartitionDetector.walkLayout(prefix, glob, "{year}/{month}");
        assertNotNull(layout);
        assertEquals(4, layout.dirOffset());
        assertEquals(2, layout.segments().size());
        assertEquals(detected.templateDepth(), layout.dirOffset() + layout.segments().size());

        // Mismatched full path depths must still fail closed.
        Map<String, Object> templateCfg = Map.of(
            "format",
            "parquet",
            "schema_resolution",
            "first_file_wins",
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            "template",
            PartitionConfig.CONFIG_PARTITIONING_PATH,
            "{year}/{month}",
            PartitionConfig.CONFIG_PARTITION_TYPES,
            "year:integer,month:integer"
        );
        Map<String, Object> autoCfg = Map.of(
            "format",
            "parquet",
            "schema_resolution",
            "first_file_wins",
            PartitionConfig.CONFIG_PARTITIONING_DETECTION,
            "auto",
            PartitionConfig.CONFIG_PARTITIONING_PATH,
            "{year}/{month}",
            PartitionConfig.CONFIG_PARTITION_TYPES,
            "year:integer,month:integer"
        );
        assertNull(
            HivePartitionFolderOrder.resolveTemplateLayout(
                PartitionConfig.fromConfig(templateCfg),
                detected.withTemplateDepth(5),
                prefix,
                glob
            )
        );
        assertNull(
            HivePartitionFolderOrder.resolveTemplateLayout(
                PartitionConfig.fromConfig(templateCfg),
                detected.withTemplateDepth(7),
                prefix,
                glob
            )
        );

        // Both TEMPLATE and AUTO match hold-off Phase-2 counted oracle with concurrency=8:
        // 1 listChildren + 1 year=2026 page + 8 speculative sibling pages (window advances past 2026 EOF) = 9 object pages
        // (10 Phase-2 LISTs), skipping year=2017 with 0 additional LISTs after bound=2026 is published.
        PartitionSortKey sortKey = holdSortKey("year", DataType.INTEGER, false, false, 10);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 8).build();
        for (Map<String, Object> cfg : List.of(templateCfg, autoCfg)) {
            ListingWalkHarness harness = new ListingWalkHarness(files, 1000);
            CountDownLatch siblingsStarted = new CountDownLatch(8);
            CountDownLatch releaseSiblings = new CountDownLatch(1);
            // Pool must exceed concurrency + 1 so blocked siblings do not starve planning of year=2026.
            ExecutorService io = Executors.newFixedThreadPool(10);
            try (
                StorageProviderRegistry registry = registry(
                    gateNonTopFolder(harness, "/hive/2026", siblingsStarted, releaseSiblings),
                    settings
                )
            ) {
                FileSplitProvider provider = new FileSplitProvider(
                    FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                    new DecompressionCodecRegistry(),
                    registry,
                    stubParquetFormatRegistry(200L),
                    settings,
                    EsExecutors.DIRECT_EXECUTOR_SERVICE
                );
                SourceMetadata meta = new SimpleSourceMetadata(List.of(), "parquet", pattern);
                SplitDiscoveryContext ctx = new SplitDiscoveryContext(meta, truncatedParquetListing(pattern), cfg, detected, List.of())
                    .withPagedListing(true)
                    .withReducingScan(true)
                    .withLive(() -> false, PlanningMemory.NONE)
                    .withPartitionSortKey(sortKey);

                PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
                provider.discoverSplitsAsync(ctx, io, page1Future);
                SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);
                assertEquals(240, page1.splits().size());
                assertTrue(((FileSplit) page1.splits().get(0)).path().toString().contains("/hive/2026/"));

                FileSplitProvider.SlotListingCoordinator coord = (FileSplitProvider.SlotListingCoordinator) page1.resume().fanOut();
                assertFalse(coord.isHoldingSpeculativeForPageOne());
                assertTrue("speculative siblings must start without page-1 hold delay", siblingsStarted.await(10, TimeUnit.SECONDS));

                SharedNumericThreshold.Supplier numSupplier = new SharedNumericThreshold.Supplier(false, false);
                SharedNumericThreshold channel = numSupplier.get();
                DynamicThreshold threshold = new DynamicThreshold("year", ElementType.LONG, false, false, channel);
                coord.setThresholdSupplier(() -> threshold);
                channel.offer(2026L);
                releaseSiblings.countDown();

                PlainActionFuture<SplitDiscoveryResult> page2Future = new PlainActionFuture<>();
                provider.discoverSplitsAsync(ctx.withResume(page1.resume()), io, page2Future);
                SplitDiscoveryResult page2 = page2Future.actionGet(10, TimeUnit.SECONDS);
                assertTrue(page2.splits().isEmpty());
                assertNull(page2.resume());
                assertEquals(1, harness.listChildrenRequests());
                assertEquals(9, harness.listObjectPages());
                assertFalse(harness.listedPrefixes().stream().anyMatch(p -> p.contains("/hive/2017")));
                Releasables.close(coord);
            } finally {
                releaseSiblings.countDown();
                terminate(io);
            }
        }
    }

    public void testTemplateCompositeDuplicateAndDeclaredUnfit() {
        PartitionSortKey yearDesc = new PartitionSortKey("year", DataType.INTEGER, false, false);
        StoragePath prefix = StoragePath.of("s3://bucket/logs");

        // Composite segment fails closed.
        TemplatePartitionDetector.WalkLayout composite = TemplatePartitionDetector.walkLayout(prefix, "*/*", "y-{year}");
        assertNotNull(composite);
        List<GlobExpander.Slot> compositeSlots = List.of(folder("s3://bucket/logs/y-2024"), folder("s3://bucket/logs/y-2026"));
        assertNull(HivePartitionFolderOrder.trySortSlots(compositeSlots, yearDesc, Map.of(), composite));

        // Duplicate placeholder {year}/{year} fails closed.
        TemplatePartitionDetector.WalkLayout duplicate = TemplatePartitionDetector.walkLayout(prefix, "*/*/*", "{year}/{year}");
        assertNotNull(duplicate);
        List<GlobExpander.Slot> dupSlots = List.of(folder("s3://bucket/logs/2024"), folder("s3://bucket/logs/2026"));
        assertNull(HivePartitionFolderOrder.trySortSlots(dupSlots, yearDesc, Map.of(), duplicate));

        // Declared unfit value maps to SQL NULL (NULLS LAST puts it after valid ints, never skipped).
        TemplatePartitionDetector.WalkLayout simple = TemplatePartitionDetector.walkLayout(prefix, "*/*", "{year}");
        assertNotNull(simple);
        List<GlobExpander.Slot> mixedSlots = List.of(
            folder("s3://bucket/logs/bad"),
            folder("s3://bucket/logs/2024"),
            folder("s3://bucket/logs/2026")
        );
        assertNull(HivePartitionFolderOrder.trySortSlots(mixedSlots, yearDesc, Map.of(), simple));
        List<GlobExpander.Slot> sorted = HivePartitionFolderOrder.trySortSlots(
            mixedSlots,
            yearDesc,
            Map.of("year", DataType.INTEGER),
            simple
        );
        assertNotNull(sorted);
        assertEquals(
            List.of("s3://bucket/logs/2026", "s3://bucket/logs/2024", "s3://bucket/logs/bad"),
            sorted.stream().map(s -> ((GlobExpander.Slot.Folder) s).prefix().toString()).toList()
        );
        SharedNumericThreshold.Supplier numSupplier = new SharedNumericThreshold.Supplier(false, false);
        SharedNumericThreshold channel = numSupplier.get();
        channel.offer(2026L);
        DynamicThreshold threshold = new DynamicThreshold("year", ElementType.LONG, false, false, channel);
        assertFalse(
            HivePartitionFolderOrder.isDominated(
                folder("s3://bucket/logs/bad"),
                yearDesc,
                threshold,
                Map.of("year", DataType.INTEGER),
                simple
            )
        );
        assertTrue(
            HivePartitionFolderOrder.isDominated(
                folder("s3://bucket/logs/2024"),
                yearDesc,
                threshold,
                Map.of("year", DataType.INTEGER),
                simple
            )
        );
    }

    public void testTemplateUnmatchedRemainingLiteralAndOtherDuplicatesFailClosed() {
        PartitionSortKey yearDescNullsFirst = new PartitionSortKey("year", DataType.INTEGER, false, true);
        StoragePath prefix = StoragePath.of("s3://bucket/logs");
        SharedNumericThreshold.Supplier numSupplier = new SharedNumericThreshold.Supplier(false, true);
        SharedNumericThreshold channel = numSupplier.get();
        channel.offer(2024L);
        DynamicThreshold bound2024 = new DynamicThreshold("year", ElementType.LONG, false, true, channel);

        // {year}/fixed with wildcard * in the literal slot: 2023/wrong/ reads year=NULL at runtime,
        // so folder 2023 must fail closed and never be pruned by a NULLS FIRST bound of 2024.
        TemplatePartitionDetector.WalkLayout wildcardLiteral = TemplatePartitionDetector.walkLayout(
            prefix,
            "*/*/*.parquet",
            "{year}/fixed"
        );
        assertNotNull(wildcardLiteral);
        List<GlobExpander.Slot> yearSlots = List.of(folder("s3://bucket/logs/2023"), folder("s3://bucket/logs/2025"));
        assertNull(HivePartitionFolderOrder.trySortSlots(yearSlots, yearDescNullsFirst, Map.of(), wildcardLiteral));
        assertFalse(
            HivePartitionFolderOrder.isNonNullTypedFolder(folder("s3://bucket/logs/2023"), yearDescNullsFirst, Map.of(), wildcardLiteral)
        );
        assertFalse(
            HivePartitionFolderOrder.isDominated(folder("s3://bucket/logs/2023"), yearDescNullsFirst, bound2024, Map.of(), wildcardLiteral)
        );

        // {year}/fixed with literal spelled directly in the glob guarantees the remaining segment matches.
        TemplatePartitionDetector.WalkLayout spelledLiteral = TemplatePartitionDetector.walkLayout(
            prefix,
            "*/fixed/*.parquet",
            "{year}/fixed"
        );
        assertNotNull(spelledLiteral);
        List<GlobExpander.Slot> sorted = HivePartitionFolderOrder.trySortSlots(yearSlots, yearDescNullsFirst, Map.of(), spelledLiteral);
        assertNotNull(sorted);
        assertEquals(
            List.of("s3://bucket/logs/2025", "s3://bucket/logs/2023"),
            sorted.stream().map(s -> ((GlobExpander.Slot.Folder) s).prefix().toString()).toList()
        );
        assertTrue(
            HivePartitionFolderOrder.isNonNullTypedFolder(folder("s3://bucket/logs/2023"), yearDescNullsFirst, Map.of(), spelledLiteral)
        );
        assertTrue(
            HivePartitionFolderOrder.isDominated(folder("s3://bucket/logs/2023"), yearDescNullsFirst, bound2024, Map.of(), spelledLiteral)
        );

        // Duplicate placeholder on another column ({year}/{month}/{month}) can reject the whole file at runtime.
        TemplatePartitionDetector.WalkLayout otherDuplicate = TemplatePartitionDetector.walkLayout(
            prefix,
            "*/*/*/*.parquet",
            "{year}/{month}/{month}"
        );
        assertNotNull(otherDuplicate);
        assertNull(HivePartitionFolderOrder.trySortSlots(yearSlots, yearDescNullsFirst, Map.of(), otherDuplicate));
        assertFalse(
            HivePartitionFolderOrder.isDominated(folder("s3://bucket/logs/2023"), yearDescNullsFirst, bound2024, Map.of(), otherDuplicate)
        );

        // Mismatched ancestor literal (fixed/{year} with wrong/2023/) must also fail closed.
        TemplatePartitionDetector.WalkLayout ancestorLiteral = TemplatePartitionDetector.walkLayout(
            prefix,
            "*/*/*.parquet",
            "fixed/{year}"
        );
        assertNotNull(ancestorLiteral);
        List<GlobExpander.Slot> mismatchedAncestor = List.of(folder("s3://bucket/logs/wrong/2023"), folder("s3://bucket/logs/fixed/2025"));
        assertNull(HivePartitionFolderOrder.trySortSlots(mismatchedAncestor, yearDescNullsFirst, Map.of(), ancestorLiteral));
        assertFalse(
            HivePartitionFolderOrder.isDominated(
                folder("s3://bucket/logs/wrong/2023"),
                yearDescNullsFirst,
                bound2024,
                Map.of(),
                ancestorLiteral
            )
        );
    }

    public void testMultiLevelPrefixStopsAtFirstNonPartitionKey() {
        Attribute year = fieldAttr("year", DataType.INTEGER);
        Attribute month = fieldAttr("month", DataType.INTEGER);
        Attribute id = fieldAttr("id", DataType.LONG);
        Attribute day = fieldAttr("day", DataType.INTEGER);
        FileList files = GlobExpander.pageFileListOf(
            List.of(entry("s3://bucket/logs/year=2026/month=12/day=31/a.parquet")),
            "s3://bucket/logs/year=*/month=*/day=*/*.parquet",
            new PartitionMetadata(Map.of("year", DataType.INTEGER, "month", DataType.INTEGER, "day", DataType.INTEGER), Map.of()),
            PartitionConfig.fromConfig(FFW),
            false
        );
        ExternalSourceExec exec = new ExternalSourceExec(
            SRC,
            "s3://bucket/logs/year=*/month=*/day=*/*.parquet",
            "parquet",
            List.of(year, month, id, day),
            FFW,
            Map.of(),
            null,
            null
        ).withFileList(files);
        TopNExec topN = new TopNExec(
            SRC,
            exec,
            List.of(
                new Order(SRC, year, Order.OrderDirection.DESC, Order.NullsPosition.LAST),
                new Order(SRC, month, Order.OrderDirection.DESC, Order.NullsPosition.LAST),
                new Order(SRC, id, Order.OrderDirection.ASC, Order.NullsPosition.LAST),
                new Order(SRC, day, Order.OrderDirection.DESC, Order.NullsPosition.LAST)
            ),
            new Literal(SRC, 10, DataType.INTEGER),
            null
        );
        PartitionSortKey resolved = capturePartitionSortKey(topN);
        assertNotNull(resolved);
        // Stops at non-partition `id`: keeps [year, month] and drops `day`.
        assertEquals(List.of("year", "month"), resolved.hierarchy().stream().map(PartitionSortKey::columnName).toList());
    }

    public void testRepeatedAncestorPartitionKeyFailsClosed() {
        PartitionSortKey yearDesc = new PartitionSortKey("year", DataType.INTEGER, false, false);
        List<GlobExpander.Slot> repeated = List.of(
            folder("s3://bucket/data/year=2020/sub/year=2026"),
            folder("s3://bucket/data/year=2020/sub/year=2019")
        );
        // Ancestor binds "year=2020", so trailing year=2026/2019 must fail closed instead of sorting or skipping.
        assertNull(HivePartitionFolderOrder.trySortSlots(repeated, yearDesc, Map.of()));

        SharedNumericThreshold.Supplier numSupplier = new SharedNumericThreshold.Supplier(false, false);
        SharedNumericThreshold numChannel = numSupplier.get();
        numChannel.offer(2020L);
        DynamicThreshold threshold = new DynamicThreshold("year", ElementType.LONG, false, false, numChannel);
        assertFalse(
            HivePartitionFolderOrder.isDominated(folder("s3://bucket/data/year=2020/sub/year=2019"), yearDesc, threshold, Map.of())
        );

        // Trailing slash on prefix still detects ancestor binding.
        assertNull(
            HivePartitionFolderOrder.trySortSlots(
                List.of(folder("s3://bucket/data/year=2020/year=2026/"), folder("s3://bucket/data/year=2020/year=2019/")),
                yearDesc,
                Map.of()
            )
        );

        // Different ancestor key ("year") does not block sorting by "month".
        List<GlobExpander.Slot> monthSlots = List.of(
            folder("s3://bucket/data/year=2020/month=01"),
            folder("s3://bucket/data/year=2020/month=10"),
            folder("s3://bucket/data/year=2020/month=02")
        );
        assertEquals(
            List.of("s3://bucket/data/year=2020/month=10", "s3://bucket/data/year=2020/month=02", "s3://bucket/data/year=2020/month=01"),
            folderPaths(
                HivePartitionFolderOrder.trySortSlots(monthSlots, new PartitionSortKey("month", DataType.INTEGER, false, false), Map.of())
            )
        );
    }

    public void testTemplateStrategyAndTemplateDepthExcluded() throws Exception {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=2024/a.csv"),
            entry("s3://bucket/logs/year=2025/b.csv"),
            entry("s3://bucket/logs/year=2026/c.csv")
        );
        String pattern = "s3://bucket/logs/*/*.csv";
        PartitionSortKey descKeyword = new PartitionSortKey("year", DataType.KEYWORD, false, false);
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        ExecutorService io = Executors.newFixedThreadPool(2);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
            PartitionMetadata templateMeta = new PartitionMetadata(Map.of("year", DataType.KEYWORD), Map.of()).withTemplateDepth(2);

            // Explicit TEMPLATE strategy with usable {year} template now orders DESC (year=2026 first).
            Map<String, Object> templateConfig = Map.of(
                "format",
                "csv",
                "schema_resolution",
                "first_file_wins",
                PartitionConfig.CONFIG_PARTITIONING_DETECTION,
                "template",
                PartitionConfig.CONFIG_PARTITIONING_PATH,
                "{year}"
            );
            SplitDiscoveryContext templateCtx = new SplitDiscoveryContext(meta, FileList.EMPTY, templateConfig, templateMeta, List.of())
                .withPagedListing(true)
                .withReducingScan(true)
                .withLive(() -> false, PlanningMemory.NONE)
                .withPartitionSortKey(descKeyword);
            PlainActionFuture<SplitDiscoveryResult> templatePage1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(templateCtx, io, templatePage1Future);
            SplitDiscoveryResult templatePage1 = templatePage1Future.actionGet(10, TimeUnit.SECONDS);
            assertTrue(((FileSplit) templatePage1.splits().get(0)).path().toString().contains("/year=2026/"));
            Releasables.close(templatePage1.resume().fanOut());

            // AUTO strategy with templateDepth >= 0 and NO pathTemplate must stay in ascending order (fail closed).
            SplitDiscoveryContext autoTemplateCtx = new SplitDiscoveryContext(meta, FileList.EMPTY, FFW, templateMeta, List.of())
                .withPagedListing(true)
                .withReducingScan(true)
                .withLive(() -> false, PlanningMemory.NONE)
                .withPartitionSortKey(descKeyword);
            PlainActionFuture<SplitDiscoveryResult> autoPage1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(autoTemplateCtx, io, autoPage1Future);
            SplitDiscoveryResult autoPage1 = autoPage1Future.actionGet(10, TimeUnit.SECONDS);
            assertTrue(((FileSplit) autoPage1.splits().get(0)).path().toString().contains("/year=2024/"));
            Releasables.close(autoPage1.resume().fanOut());

            // AUTO strategy with usable pathTemplate and templateDepth >= 0 orders DESC.
            Map<String, Object> autoWithPathConfig = Map.of(
                "format",
                "csv",
                "schema_resolution",
                "first_file_wins",
                PartitionConfig.CONFIG_PARTITIONING_DETECTION,
                "auto",
                PartitionConfig.CONFIG_PARTITIONING_PATH,
                "{year}"
            );
            SplitDiscoveryContext autoPathCtx = new SplitDiscoveryContext(meta, FileList.EMPTY, autoWithPathConfig, templateMeta, List.of())
                .withPagedListing(true)
                .withReducingScan(true)
                .withLive(() -> false, PlanningMemory.NONE)
                .withPartitionSortKey(descKeyword);
            PlainActionFuture<SplitDiscoveryResult> autoPathPage1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(autoPathCtx, io, autoPathPage1Future);
            SplitDiscoveryResult autoPathPage1 = autoPathPage1Future.actionGet(10, TimeUnit.SECONDS);
            assertTrue(((FileSplit) autoPathPage1.splits().get(0)).path().toString().contains("/year=2026/"));
            Releasables.close(autoPathPage1.resume().fanOut());

            // NONE strategy must also stay in ascending order.
            Map<String, Object> noneConfig = Map.of(
                "format",
                "csv",
                "schema_resolution",
                "first_file_wins",
                PartitionConfig.CONFIG_PARTITIONING_DETECTION,
                "none"
            );
            PartitionMetadata plainMeta = new PartitionMetadata(Map.of("year", DataType.KEYWORD), Map.of());
            SplitDiscoveryContext noneCtx = new SplitDiscoveryContext(meta, FileList.EMPTY, noneConfig, plainMeta, List.of())
                .withPagedListing(true)
                .withReducingScan(true)
                .withLive(() -> false, PlanningMemory.NONE)
                .withPartitionSortKey(descKeyword);
            PlainActionFuture<SplitDiscoveryResult> nonePage1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(noneCtx, io, nonePage1Future);
            SplitDiscoveryResult nonePage1 = nonePage1Future.actionGet(10, TimeUnit.SECONDS);
            assertTrue(((FileSplit) nonePage1.splits().get(0)).path().toString().contains("/year=2024/"));
            Releasables.close(nonePage1.resume().fanOut());
        } finally {
            terminate(io);
        }
    }

    public void testNonSkippedExhaustedSlotStillThrowsIllegalStateException() throws Exception {
        List<StorageEntry> files = List.of(entry("s3://bucket/logs/year=2025/a.csv"), entry("s3://bucket/logs/year=2026/b.csv"));
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 1).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            PartitionSortKey sortKey = new PartitionSortKey("year", DataType.INTEGER, false, false);
            List<GlobExpander.Slot> slots = List.of(folder("s3://bucket/logs/year=2026"), folder("s3://bucket/logs/year=2025"));
            FileSplitProvider.SlotListingCoordinator coordinator = new FileSplitProvider.SlotListingCoordinator(
                provider,
                "s3://bucket/logs/year=*/*.csv",
                StoragePath.of("s3://bucket/logs/"),
                "year=*/*.csv",
                FFW,
                new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of()),
                null,
                PartitionConfig.fromConfig(FFW),
                ExclusionConfig.fromConfig(FFW).compile(),
                slots,
                () -> {},
                new AtomicInteger(),
                1,
                true,
                sortKey
            );
            SplitDiscoveryContext ctx = pagedHiveContext("s3://bucket/logs/year=*/*.csv", Map.of("year", DataType.INTEGER))
                .withPartitionSortKey(sortKey);

            PlainActionFuture<FileSplitProvider.ListedPage> page0Future = new PlainActionFuture<>();
            coordinator.nextPage(
                0,
                null,
                ctx,
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                null,
                null,
                ActionListener.wrap(page0Future::onResponse, page0Future::onFailure)
            );
            FileSplitProvider.ListedPage page0 = page0Future.actionGet(10, TimeUnit.SECONDS);
            assertNotNull(page0.nextResume());
            assertEquals(1, page0.nextResume().slotIndex());

            // Slot 0 exhausted normally (not skipped by bound): requesting it again must still throw.
            PlainActionFuture<FileSplitProvider.ListedPage> staleFuture = new PlainActionFuture<>();
            coordinator.nextPage(
                0,
                null,
                ctx,
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                null,
                null,
                ActionListener.wrap(staleFuture::onResponse, staleFuture::onFailure)
            );
            expectThrows(IllegalStateException.class, () -> staleFuture.actionGet(10, TimeUnit.SECONDS));
            coordinator.close();
        }
    }

    public void testInFlightFailureOnBoundSkippedSlotIgnored() throws Exception {
        verifyLateInFlightOutcomeOnBoundSkippedSlot(true);
    }

    public void testInFlightCompletionOnBoundSkippedSlotIgnored() throws Exception {
        verifyLateInFlightOutcomeOnBoundSkippedSlot(false);
    }

    private void verifyLateInFlightOutcomeOnBoundSkippedSlot(boolean failSkippedSlot) throws Exception {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=2026/a.csv"),
            entry("s3://bucket/logs/year=2026/b.csv"),
            entry("s3://bucket/logs/year=2025/c.csv"),
            entry("s3://bucket/logs/year=" + HivePartitionDetector.HIVE_DEFAULT_PARTITION + "/d.csv")
        );
        String pattern = "s3://bucket/logs/year=*/*.csv";
        PartitionSortKey sortKey = new PartitionSortKey("year", DataType.INTEGER, false, false);
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        CountDownLatch year2025Started = new CountDownLatch(1);
        CountDownLatch releaseYear2025 = new CountDownLatch(1);
        harness.setDelayListObjectsContaining("year=2025");
        harness.setListObjectsDelayNanos(() -> {
            year2025Started.countDown();
            awaitQuietly(releaseYear2025);
            return 0L;
        });
        if (failSkippedSlot) {
            harness.setFailListObjectsContaining("year=2025");
        }

        ExecutorService io = Executors.newFixedThreadPool(4);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            SplitDiscoveryContext ctx = pagedHiveContext(pattern, Map.of("year", DataType.INTEGER)).withPartitionSortKey(sortKey);

            // Page 1: year=2026/a.csv (look-ahead held).
            PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, page1Future);
            SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);
            assertTrue(((FileSplit) page1.splits().get(0)).path().toString().contains("/year=2026/"));

            // Page 2: year=2026/b.csv (year=2025 speculative LIST is already in flight with hold off).
            PlainActionFuture<SplitDiscoveryResult> page2Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx.withResume(page1.resume()), io, page2Future);
            assertTrue(year2025Started.await(10, TimeUnit.SECONDS));
            SplitDiscoveryResult page2 = page2Future.actionGet(10, TimeUnit.SECONDS);
            assertTrue(((FileSplit) page2.splits().get(0)).path().toString().contains("/year=2026/"));
            assertNotNull(page2.resume());

            // Certify bound 2026 while year=2025 is still in flight; page 3 must skip year=2025 and read NULL folder.
            SharedNumericThreshold.Supplier numSupplier = new SharedNumericThreshold.Supplier(false, false);
            SharedNumericThreshold numChannel = numSupplier.get();
            numChannel.offer(2026L);
            DynamicThreshold threshold = new DynamicThreshold("year", ElementType.LONG, false, false, numChannel);

            ExternalSliceQueue queue = new ExternalSliceQueue(
                List.of(),
                new ListingContinuation(ctx, page2.resume(), null, page2.planningReservation()),
                0,
                0
            );
            queue.setFolderThresholdSupplier(() -> threshold);
            queue.setRefill((cont, cancelled, listener) -> provider.discoverSplitsAsync(ctx.withResume(cont.resume()), io, listener));
            try {
                PlainActionFuture<Void> refill = new PlainActionFuture<>();
                queue.refill(() -> false).addListener(refill);

                // Wait until year=2025 has been marked skippedByBound and the NULL folder is dispatched.
                assertBusy(
                    () -> assertTrue(
                        harness.listedPrefixes().stream().anyMatch(p -> p.contains(HivePartitionDetector.HIVE_DEFAULT_PARTITION))
                    )
                );

                // Release the in-flight year=2025 LIST (failure or late success) so it lands on a bound-skipped slot.
                releaseYear2025.countDown();
                refill.actionGet(10, TimeUnit.SECONDS);

                ExternalSplit split = queue.nextSplit();
                assertNotNull(split);
                assertTrue(((FileSplit) split).path().toString().contains("/year=__HIVE_DEFAULT_PARTITION__/d.csv"));
                assertNull(queue.nextSplit());
                assertFalse(queue.needsRefill());
            } finally {
                releaseYear2025.countDown();
                queue.close();
            }
        } finally {
            terminate(io);
        }
    }

    public void testPrePrimedReservationReleasedWhenSlotSkipped() throws Exception {
        List<StorageEntry> files = List.of(entry("s3://bucket/logs/year=2024/a.csv"), entry("s3://bucket/logs/year=2026/b.csv"));
        ListingWalkHarness harness = new ListingWalkHarness(files, 1);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE, null, registry, null, settings);
            PartitionSortKey sortKey = new PartitionSortKey("year", DataType.INTEGER, false, false);
            List<GlobExpander.Slot> slots = List.of(folder("s3://bucket/logs/year=2026"), folder("s3://bucket/logs/year=2024"));
            FileSplitProvider.SlotListingCoordinator coordinator = new FileSplitProvider.SlotListingCoordinator(
                provider,
                "s3://bucket/logs/year=*/*.csv",
                StoragePath.of("s3://bucket/logs/"),
                "year=*/*.csv",
                FFW,
                new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of()),
                null,
                PartitionConfig.fromConfig(FFW),
                ExclusionConfig.fromConfig(FFW).compile(),
                slots,
                () -> {},
                new AtomicInteger(),
                2,
                true,
                sortKey
            );
            AtomicBoolean prePrimedClosed = new AtomicBoolean();
            Releasable prePrimedRes = () -> prePrimedClosed.set(true);
            coordinator.primeSlotPage(1, new StorageProvider.ListingPage(List.of(), null), prePrimedRes);

            SplitDiscoveryContext ctx = pagedHiveContext("s3://bucket/logs/year=*/*.csv", Map.of("year", DataType.INTEGER))
                .withPartitionSortKey(sortKey);
            // Advance slot 0 (year=2026) so nextEmitSlot == 1, then certify bound 2026 before calling nextPage(1).
            PlainActionFuture<FileSplitProvider.ListedPage> page0Future = new PlainActionFuture<>();
            coordinator.nextPage(
                0,
                null,
                ctx,
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                null,
                null,
                ActionListener.wrap(page0Future::onResponse, page0Future::onFailure)
            );
            FileSplitProvider.ListedPage page0 = page0Future.actionGet(10, TimeUnit.SECONDS);
            assertNotNull(page0.nextResume());
            assertEquals(1, page0.nextResume().slotIndex());

            SharedNumericThreshold.Supplier numSupplier = new SharedNumericThreshold.Supplier(false, false);
            SharedNumericThreshold numChannel = numSupplier.get();
            numChannel.offer(2026L);
            DynamicThreshold threshold = new DynamicThreshold("year", ElementType.LONG, false, false, numChannel);
            coordinator.setThresholdSupplier(() -> threshold);

            PlainActionFuture<FileSplitProvider.ListedPage> future = new PlainActionFuture<>();
            coordinator.nextPage(
                1,
                null,
                ctx,
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                null,
                null,
                ActionListener.wrap(future::onResponse, future::onFailure)
            );
            FileSplitProvider.ListedPage eof = future.actionGet(10, TimeUnit.SECONDS);

            assertNull(eof.nextResume());
            assertTrue(eof.files().isEmpty());
            assertTrue("pre-primed reservation must be released on skip", prePrimedClosed.get());
            coordinator.close();
        }
    }

    // -------------------------------------------------------------------------
    // SplitDiscoveryPhase PartitionSortKey extraction tests
    // -------------------------------------------------------------------------

    public void testSplitDiscoveryPhaseExtractsPartitionSortKeyOnlyForEligibleTopN() {
        Attribute year = fieldAttr("year", DataType.INTEGER);
        Attribute id = fieldAttr("id", DataType.LONG);
        FileList hiveFileList = GlobExpander.pageFileListOf(
            List.of(entry("s3://bucket/logs/year=2026/a.parquet")),
            "s3://bucket/logs/year=*/*.parquet",
            new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of()),
            PartitionConfig.fromConfig(FFW),
            false
        );
        ExternalSourceExec exec = new ExternalSourceExec(
            SRC,
            "s3://bucket/logs/year=*/*.parquet",
            "parquet",
            List.of(year, id),
            FFW,
            Map.of(),
            null,
            null
        ).withFileList(hiveFileList);

        // Eligible: TopNExec -> ExchangeExec -> ProjectExec -> FilterExec -> ExternalSourceExec
        PhysicalPlan eligible = new TopNExec(
            SRC,
            new ExchangeExec(
                SRC,
                new ProjectExec(SRC, new FilterExec(SRC, exec, new Equals(SRC, id, new Literal(SRC, 1L, DataType.LONG))), List.of(year, id))
            ),
            List.of(new Order(SRC, year, Order.OrderDirection.DESC, Order.NullsPosition.LAST)),
            new Literal(SRC, 10, DataType.INTEGER),
            null
        );
        PartitionSortKey extracted = capturePartitionSortKey(eligible);
        assertEquals(new PartitionSortKey("year", DataType.INTEGER, false, false), extracted);

        // Excluded: TopNByExec (per-group)
        PhysicalPlan topNBy = new TopNByExec(
            SRC,
            exec,
            List.of(new Order(SRC, year, Order.OrderDirection.DESC, Order.NullsPosition.LAST)),
            new Literal(SRC, 10, DataType.INTEGER),
            List.of(id),
            null
        );
        assertNull(capturePartitionSortKey(topNBy));

        // Excluded: LimitExec
        assertNull(capturePartitionSortKey(new LimitExec(SRC, exec, new Literal(SRC, 10, DataType.INTEGER), null)));

        // Excluded: computed leading sort expression
        PhysicalPlan computed = new TopNExec(
            SRC,
            exec,
            List.of(new Order(SRC, new Abs(SRC, year), Order.OrderDirection.DESC, Order.NullsPosition.LAST)),
            new Literal(SRC, 10, DataType.INTEGER),
            null
        );
        assertNull(capturePartitionSortKey(computed));

        // Excluded: non-partition sort key
        PhysicalPlan nonPartition = new TopNExec(
            SRC,
            exec,
            List.of(new Order(SRC, id, Order.OrderDirection.DESC, Order.NullsPosition.LAST)),
            new Literal(SRC, 10, DataType.INTEGER),
            null
        );
        assertNull(capturePartitionSortKey(nonPartition));

        // Excluded: renamed partition column via ProjectExec (different attribute id)
        Alias renamedYear = new Alias(SRC, "year_alias", year);
        PhysicalPlan renamed = new TopNExec(
            SRC,
            new ProjectExec(SRC, exec, List.of(renamedYear, id)),
            List.of(new Order(SRC, renamedYear.toAttribute(), Order.OrderDirection.DESC, Order.NullsPosition.LAST)),
            new Literal(SRC, 10, DataType.INTEGER),
            null
        );
        assertNull(capturePartitionSortKey(renamed));

        // Excluded: mismatched Attribute dataType vs partitionInfo type
        Attribute widenedYear = fieldAttr("year", DataType.LONG);
        ExternalSourceExec mismatchedExec = new ExternalSourceExec(
            SRC,
            "s3://bucket/logs/year=*/*.parquet",
            "parquet",
            List.of(widenedYear, id),
            FFW,
            Map.of(),
            null,
            null
        ).withFileList(hiveFileList);
        PhysicalPlan mismatched = new TopNExec(
            SRC,
            mismatchedExec,
            List.of(new Order(SRC, widenedYear, Order.OrderDirection.DESC, Order.NullsPosition.LAST)),
            new Literal(SRC, 10, DataType.INTEGER),
            null
        );
        assertNull(capturePartitionSortKey(mismatched));
    }

    public void testGuardedRelationsExtractsLeadingSortForFragmentPath() {
        Attribute year = fieldAttr("year", DataType.INTEGER);
        Attribute id = fieldAttr("id", DataType.LONG);
        SourceMetadata meta = new SimpleSourceMetadata(List.of(), "parquet", "s3://bucket/logs/year=*/*.parquet");
        FileList hiveFileList = GlobExpander.pageFileListOf(
            List.of(),
            "s3://bucket/logs/year=*/*.parquet",
            new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of()),
            PartitionConfig.fromConfig(FFW),
            false
        );
        ExternalRelation rel = new ExternalRelation(
            SRC,
            "s3://bucket/logs/year=*/*.parquet",
            meta,
            List.of(year, id),
            hiveFileList,
            Map.of()
        );

        // Project -> TopN -> ExternalRelation (fragment shape from ExternalPagedReducerIT)
        TopN topN = new TopN(
            SRC,
            rel,
            List.of(
                new Order(SRC, year, Order.OrderDirection.DESC, Order.NullsPosition.FIRST),
                new Order(SRC, id, Order.OrderDirection.ASC, Order.NullsPosition.LAST)
            ),
            new Literal(SRC, 10, DataType.INTEGER),
            false
        );
        List<SplitDiscoveryPhase.GuardedRelation> guarded = SplitDiscoveryPhase.guardedRelations(new Project(SRC, topN, List.of(year, id)));
        assertEquals(1, guarded.size());
        SplitDiscoveryPhase.LeadingSortCandidate candidate = guarded.getFirst().leadingSort();
        assertNotNull(candidate);
        assertEquals(year.id(), candidate.attribute().id());
        assertFalse(candidate.ascending());
        assertTrue(candidate.nullsFirst());

        // Excluded: Limit between TopN and ExternalRelation
        TopN behindLimit = new TopN(
            SRC,
            new Limit(SRC, new Literal(SRC, 5, DataType.INTEGER), rel),
            List.of(new Order(SRC, year, Order.OrderDirection.DESC, Order.NullsPosition.LAST)),
            new Literal(SRC, 10, DataType.INTEGER),
            false
        );
        assertNull(SplitDiscoveryPhase.guardedRelations(behindLimit).getFirst().leadingSort());

        // Excluded: TopNBy
        TopNBy topNBy = new TopNBy(
            SRC,
            rel,
            List.of(new Order(SRC, year, Order.OrderDirection.DESC, Order.NullsPosition.LAST)),
            new Literal(SRC, 10, DataType.INTEGER),
            List.of(id)
        );
        assertNull(SplitDiscoveryPhase.guardedRelations(topNBy).getFirst().leadingSort());
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private static PartitionSortKey capturePartitionSortKey(PhysicalPlan plan) {
        RecordingSplitProvider recorder = new RecordingSplitProvider();
        PlainActionFuture<SplitDiscoveryPhase.Result> future = new PlainActionFuture<>();
        SplitDiscoveryPhase.resolveExternalSplitsWithStatsAsync(
            plan,
            Map.of("parquet", testFactory(recorder)),
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            List.of(),
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            future
        );
        future.actionGet(30, TimeUnit.SECONDS);
        return recorder.lastContext.partitionSortKey();
    }

    private static Attribute fieldAttr(String name, DataType type) {
        return new FieldAttribute(SRC, name, new EsField(name, type, Map.of(), false, EsField.TimeSeriesFieldType.NONE));
    }

    private static GlobExpander.Slot.Folder folder(String uri) {
        return new GlobExpander.Slot.Folder(StoragePath.of(uri), "");
    }

    private static List<String> folderPaths(List<GlobExpander.Slot> slots) {
        assertNotNull(slots);
        List<String> out = new ArrayList<>(slots.size());
        for (GlobExpander.Slot slot : slots) {
            out.add(((GlobExpander.Slot.Folder) slot).prefix().toString());
        }
        return out;
    }

    private static StorageEntry entry(String uri) {
        return new StorageEntry(StoragePath.of(uri), 100L, Instant.EPOCH);
    }

    private static FileList truncatedParquetListing(String pattern) {
        return GlobExpander.truncatedFileListOf(List.of(entry("s3://bucket/logs/placeholder.parquet")), pattern);
    }

    private static SplitDiscoveryContext pagedContextFor(
        String pattern,
        Map<String, DataType> partitionColumns,
        List<Expression> hints,
        Map<String, Object> config
    ) {
        String format = (String) config.get("format");
        SourceMetadata meta = new SimpleSourceMetadata(List.of(), format, pattern);
        PartitionMetadata partMeta = new PartitionMetadata(partitionColumns, Map.of());
        FileList prelisted = "csv".equals(format) ? FileList.EMPTY : truncatedParquetListing(pattern);
        return new SplitDiscoveryContext(meta, prelisted, config, partMeta, hints).withPagedListing(true)
            .withReducingScan(true)
            .withLive(() -> false, PlanningMemory.NONE);
    }

    private static SplitDiscoveryContext pagedParquetContext(String pattern, Map<String, DataType> partitionColumns) {
        return pagedContextFor(pattern, partitionColumns, List.of(), PARQUET_FFW);
    }

    private static PartitionSortKey holdSortKey(String column, DataType type, boolean ascending, boolean nullsFirst, int limit) {
        return new PartitionSortKey(column, type, ascending, nullsFirst, List.of(), true, limit);
    }

    /**
     * Registers a minimal {@link RangeAwareFormatReader} stub under {@code "parquet"} reporting
     * {@code rowsPerFile} per file so coordinator listing tests can exercise Gate A and Gate B
     * without generating binary Parquet files on disk.
     */
    private static FormatReaderRegistry stubParquetFormatRegistry(long rowsPerFile) {
        FormatReaderRegistry registry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        registry.registerLazy("parquet", (s, bf) -> new StubParquetReader(rowsPerFile), Settings.EMPTY, null);
        registry.registerExtension(".parquet", "parquet");
        return registry;
    }

    private static final class StubParquetReader implements RangeAwareFormatReader, NoConfigFormatReader {
        private final long rowsPerFile;

        StubParquetReader(long rowsPerFile) {
            this.rowsPerFile = rowsPerFile;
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
        public FormatReader withConfig(Map<String, Object> config) {
            return this;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            return null;
        }

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        @Override
        public List<SplitRange> discoverSplitRanges(StorageObject object) {
            if (rowsPerFile < 0) {
                return List.of();
            }
            return List.of(
                new SplitRange(
                    0L,
                    100L,
                    Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, rowsPerFile),
                    null,
                    SplitStats.of(Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, rowsPerFile))
                )
            );
        }

        @Override
        public CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) {
            throw new UnsupportedOperationException("not used in listing tests");
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
            throw new UnsupportedOperationException("not used in listing tests");
        }

        @Override
        public void close() {}
    }

    private static SplitDiscoveryContext pagedHiveContext(String pattern, Map<String, DataType> partitionColumns) {
        SourceMetadata meta = new SimpleSourceMetadata(List.of(), "csv", pattern);
        PartitionMetadata partMeta = new PartitionMetadata(partitionColumns, Map.of());
        return new SplitDiscoveryContext(meta, FileList.EMPTY, FFW, partMeta, List.of()).withPagedListing(true)
            .withReducingScan(true)
            .withLive(() -> false, PlanningMemory.NONE);
    }

    private static StorageProviderRegistry registry(StorageProvider harness, Settings settings) {
        StorageProviderRegistry registry = new StorageProviderRegistry(settings);
        registry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> harness));
        return registry;
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            if (latch.await(30, TimeUnit.SECONDS) == false) {
                throw new AssertionError("timed out waiting for latch");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    private static void terminate(ExecutorService executor) throws InterruptedException {
        executor.shutdownNow();
        assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS));
    }

    private static ExternalSourceFactory testFactory(SplitProvider provider) {
        return new ExternalSourceFactory() {
            @Override
            public void validateConfig(String location, Map<String, Object> config) {
                throw new UnsupportedOperationException("not needed");
            }

            @Override
            public String type() {
                return "test";
            }

            @Override
            public boolean canHandle(String location) {
                return true;
            }

            @Override
            public SourceMetadata resolveMetadata(String location, Map<String, Object> config) {
                return null;
            }

            @Override
            public SplitProvider splitProvider() {
                return provider;
            }
        };
    }

    public void testMultiKeyGateARejectedMatchesFlatNoDescentRail() throws Exception {
        // 3 years x 4 months x 2 days x 1 file -> flat rail uses 1 root listChildren + per-year listObjectsPage.
        // Descent on a rejected (zero-match / non-hold) multi-key query must NOT issue inner listChildren calls.
        List<StorageEntry> files = new ArrayList<>();
        for (int year = 2024; year <= 2026; year++) {
            for (int month = 1; month <= 4; month++) {
                for (int day = 1; day <= 2; day++) {
                    files.add(
                        entry(String.format(Locale.ROOT, "s3://bucket/logs/year=%d/month=%02d/day=%02d/part-0.parquet", year, month, day))
                    );
                }
            }
        }
        String pattern = "s3://bucket/logs/**";
        PartitionSortKey twoLevelNoHold = new PartitionSortKey(
            "year",
            DataType.INTEGER,
            false,
            false,
            List.of(new PartitionSortKey("month", DataType.INTEGER, false, false))
        );
        PartitionSortKey threeLevelHold = new PartitionSortKey(
            "year",
            DataType.INTEGER,
            false,
            false,
            List.of(
                new PartitionSortKey("month", DataType.INTEGER, false, false),
                new PartitionSortKey("day", DataType.INTEGER, false, false)
            ),
            true,
            10
        );
        Map<String, DataType> partTypes = Map.of("year", DataType.INTEGER, "month", DataType.INTEGER, "day", DataType.INTEGER);
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        ExecutorService io = Executors.newFixedThreadPool(4);
        try {
            // 1. BASE oracle (no partitionSortKey).
            ListingWalkHarness baseHarness = new ListingWalkHarness(files, 1000);
            Set<String> baseFiles = drainAllFiles(baseHarness, pattern, partTypes, null, List.of(), PARQUET_FFW, settings, io);

            // 2. Two-level non-hold key (e.g. WHERE after EVAL stripped holdEligible).
            ListingWalkHarness twoHarness = new ListingWalkHarness(files, 1000);
            Set<String> twoFiles = drainAllFiles(twoHarness, pattern, partTypes, twoLevelNoHold, List.of(), PARQUET_FFW, settings, io);
            assertEquals(baseFiles, twoFiles);
            assertEquals("rejected 2-level must stay on flat rail", baseHarness.listChildrenRequests(), twoHarness.listChildrenRequests());
            assertEquals("rejected 2-level object LISTs must match BASE", baseHarness.listObjectPages(), twoHarness.listObjectPages());

            // 3. Three-level key with holdEligible=true BUT non-empty data filterHint (Gate A rejects).
            Attribute idAttr = fieldAttr("id", DataType.LONG);
            ListingWalkHarness threeHarness = new ListingWalkHarness(files, 1000);
            Set<String> threeFiles = drainAllFiles(
                threeHarness,
                pattern,
                partTypes,
                threeLevelHold,
                List.of(new Equals(SRC, idAttr, new Literal(SRC, -1L, DataType.LONG))),
                PARQUET_FFW,
                settings,
                io
            );
            assertEquals(baseFiles, threeFiles);
            assertEquals(
                "Gate A-rejected 3-level must stay on flat rail",
                baseHarness.listChildrenRequests(),
                threeHarness.listChildrenRequests()
            );
            assertEquals(
                "Gate A-rejected 3-level object LISTs must match BASE",
                baseHarness.listObjectPages(),
                threeHarness.listObjectPages()
            );
        } finally {
            terminate(io);
        }
    }

    public void testGateARejectedMatrixPinsBaseRailAndOverlap() throws Exception {
        List<StorageEntry> files = List.of(
            entry("s3://bucket/logs/year=2024/month=01/a.parquet"),
            entry("s3://bucket/logs/year=2024/month=02/b.parquet"),
            entry("s3://bucket/logs/year=2025/month=01/c.parquet"),
            entry("s3://bucket/logs/year=2026/month=01/d.parquet")
        );
        List<StorageEntry> csvFiles = List.of(
            entry("s3://bucket/logs/year=2024/month=01/a.csv"),
            entry("s3://bucket/logs/year=2025/month=01/b.csv"),
            entry("s3://bucket/logs/year=2026/month=01/c.csv")
        );
        List<StorageEntry> nullOuterFiles = List.of(
            entry("s3://bucket/logs/year=" + HivePartitionDetector.HIVE_DEFAULT_PARTITION + "/month=01/a.parquet"),
            entry("s3://bucket/logs/year=2025/month=01/b.parquet"),
            entry("s3://bucket/logs/year=2026/month=01/c.parquet")
        );
        List<StorageEntry> looseRootFiles = List.of(
            entry("s3://bucket/logs/root.parquet"),
            entry("s3://bucket/logs/year=2025/month=01/b.parquet"),
            entry("s3://bucket/logs/year=2026/month=01/c.parquet")
        );
        String pqPattern = "s3://bucket/logs/**";
        Map<String, DataType> partTypes = Map.of("year", DataType.INTEGER, "month", DataType.INTEGER);
        PartitionSortKey multiHold = new PartitionSortKey(
            "year",
            DataType.INTEGER,
            false,
            false,
            List.of(new PartitionSortKey("month", DataType.INTEGER, false, false)),
            true,
            10
        );
        PartitionSortKey multiNoHold = new PartitionSortKey(
            "year",
            DataType.INTEGER,
            false,
            false,
            List.of(new PartitionSortKey("month", DataType.INTEGER, false, false))
        );
        PartitionSortKey multiNullFirstHold = new PartitionSortKey(
            "year",
            DataType.INTEGER,
            false,
            true,
            List.of(new PartitionSortKey("month", DataType.INTEGER, false, true)),
            true,
            10
        );
        Attribute idAttr = fieldAttr("id", DataType.LONG);
        Attribute yearAttr = fieldAttr("year", DataType.INTEGER);
        Map<String, Object> skipRowCfg = Map.of("format", "parquet", "schema_resolution", "first_file_wins", "error_mode", "skip_row");
        Settings settings = Settings.builder().put("esql.external.max_concurrent_requests", 2).build();
        ExecutorService io = Executors.newFixedThreadPool(4);
        try {
            record Case(
                String name,
                List<StorageEntry> entries,
                String pattern,
                PartitionSortKey key,
                List<Expression> hints,
                Map<String, Object> cfg
            ) {}
            List<Case> cases = List.of(
                new Case("where-after-eval-no-hold", files, pqPattern, multiNoHold, List.of(), PARQUET_FFW),
                new Case(
                    "partial-pushdown-data-hint",
                    files,
                    pqPattern,
                    multiHold,
                    List.of(new Equals(SRC, idAttr, new Literal(SRC, 1L, DataType.LONG))),
                    PARQUET_FFW
                ),
                new Case(
                    "partition-only-filter-hint",
                    files,
                    pqPattern,
                    multiHold,
                    List.of(new GreaterThanOrEqual(SRC, yearAttr, new Literal(SRC, 2024, DataType.INTEGER))),
                    PARQUET_FFW
                ),
                new Case("csv-reader", csvFiles, "s3://bucket/logs/year=*/month=*/*.csv", multiHold, List.of(), FFW),
                new Case("skip-row-non-fail-fast", files, pqPattern, multiHold, List.of(), skipRowCfg),
                new Case("leading-root-file", looseRootFiles, pqPattern, multiHold, List.of(), PARQUET_FFW),
                new Case("null-outer-nulls-first", nullOuterFiles, pqPattern, multiNullFirstHold, List.of(), PARQUET_FFW)
            );
            for (Case c : cases) {
                ListingWalkHarness baseHarness = new ListingWalkHarness(c.entries(), 1000);
                Set<String> baseFiles = drainAllFiles(baseHarness, c.pattern(), partTypes, null, c.hints(), c.cfg(), settings, io);

                ListingWalkHarness h = new ListingWalkHarness(c.entries(), 1000);
                try (StorageProviderRegistry registry = registry(h, settings)) {
                    FileSplitProvider provider = new FileSplitProvider(
                        FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                        new DecompressionCodecRegistry(),
                        registry,
                        stubParquetFormatRegistry(10L),
                        settings,
                        EsExecutors.DIRECT_EXECUTOR_SERVICE
                    );
                    SplitDiscoveryContext ctx = pagedContextFor(c.pattern(), partTypes, c.hints(), c.cfg()).withPartitionSortKey(c.key());
                    PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
                    provider.discoverSplitsAsync(ctx, io, page1Future);
                    SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);
                    if (page1.resume() != null && page1.resume().fanOut() instanceof FileSplitProvider.SlotListingCoordinator coord) {
                        assertFalse(c.name() + " must not hold page 1", coord.isHoldingSpeculativeForPageOne());
                        // Also pin batched nextSplits(int...) low-water claim path matches BASE when hold is off.
                        ExternalSliceQueue queue = new ExternalSliceQueue(
                            page1.splits(),
                            new ListingContinuation(ctx, page1.resume(), null, page1.planningReservation()),
                            10,
                            10
                        );
                        AtomicBoolean refillCalled = new AtomicBoolean();
                        queue.setFolderThresholdSupplier(() -> null);
                        queue.setRefill((cont, cancelled, listener) -> {
                            refillCalled.set(true);
                            listener.onResponse(SplitDiscoveryResult.of(List.of()));
                        });
                        List<ExternalSplit> batch = queue.nextSplits(1);
                        assertFalse(batch.isEmpty());
                        assertTrue(c.name() + " batched nextSplits must kick low-water refill when hold is off", refillCalled.get());
                        queue.close();
                        Releasables.close(coord);
                    }
                }

                ListingWalkHarness drainHarness = new ListingWalkHarness(c.entries(), 1000);
                Set<String> actualFiles = drainAllFiles(drainHarness, c.pattern(), partTypes, c.key(), c.hints(), c.cfg(), settings, io);
                assertEquals(c.name() + " files", baseFiles, actualFiles);
                assertEquals(
                    c.name() + " must match BASE listChildren count",
                    baseHarness.listChildrenRequests(),
                    drainHarness.listChildrenRequests()
                );
                assertEquals(
                    c.name() + " must match BASE listObjectPages count",
                    baseHarness.listObjectPages(),
                    drainHarness.listObjectPages()
                );
            }
        } finally {
            terminate(io);
        }
    }

    public void testZeroMatchMultiKeyMatchesBase21Lists() throws Exception {
        // Zero-match multi-key oracle: 10 years x 12 months x 100 files = 12,000 files, listPageSize=1000.
        // Zero-match data filter hint with SORT year DESC, month DESC must reject Gate A/B,
        // keep descent off, and issue exactly 1 root listChildren + 20 object LISTs = 21 LISTs matching BASE.
        List<StorageEntry> files = new ArrayList<>(12_000);
        for (int year = 2017; year <= 2026; year++) {
            for (int month = 1; month <= 12; month++) {
                for (int i = 0; i < 100; i++) {
                    files.add(entry(String.format(Locale.ROOT, "s3://bucket/logs/year=%d/month=%02d/part-%03d.parquet", year, month, i)));
                }
            }
        }
        String pattern = "s3://bucket/logs/**";
        Map<String, DataType> partTypes = Map.of("year", DataType.INTEGER, "month", DataType.INTEGER);
        PartitionSortKey multiKey = new PartitionSortKey(
            "year",
            DataType.INTEGER,
            false,
            false,
            List.of(new PartitionSortKey("month", DataType.INTEGER, false, false)),
            true,
            10
        );
        Attribute idAttr = fieldAttr("id", DataType.LONG);
        List<Expression> zeroMatchHint = List.of(new Equals(SRC, idAttr, new Literal(SRC, -1L, DataType.LONG)));
        Settings settings = Settings.builder()
            .put("esql.external.listing.max_objects", 20_000)
            .put("esql.external.listing.concurrency", 1)
            .build();
        ExecutorService io = Executors.newFixedThreadPool(1);
        try {
            ListingWalkHarness baseHarness = new ListingWalkHarness(files, 1000);
            Set<String> baseFiles = drainAllFiles(baseHarness, pattern, partTypes, null, zeroMatchHint, PARQUET_FFW, settings, io);
            assertEquals(12_000, baseFiles.size());
            assertEquals("BASE must issue 1 root listChildren", 1, baseHarness.listChildrenRequests());
            assertEquals("BASE must issue 20 object LIST pages (2 per year)", 20, baseHarness.listObjectPages());

            ListingWalkHarness candHarness = new ListingWalkHarness(files, 1000);
            Set<String> candFiles = new HashSet<>();
            try (StorageProviderRegistry registry = registry(candHarness, settings)) {
                FileSplitProvider provider = new FileSplitProvider(
                    FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                    new DecompressionCodecRegistry(),
                    registry,
                    stubParquetFormatRegistry(10L),
                    settings,
                    EsExecutors.DIRECT_EXECUTOR_SERVICE
                );
                SplitDiscoveryContext ctx = pagedContextFor(pattern, partTypes, zeroMatchHint, PARQUET_FFW).withPartitionSortKey(multiKey);
                PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
                provider.discoverSplitsAsync(ctx, io, page1Future);
                SplitDiscoveryResult page1 = page1Future.actionGet(10, TimeUnit.SECONDS);
                FileSplitProvider.SlotListingCoordinator coord = (FileSplitProvider.SlotListingCoordinator) page1.resume().fanOut();
                try {
                    assertFalse("Gate A-rejected zero-match query must not hold for page 1", coord.isHoldingSpeculativeForPageOne());
                    page1.splits().forEach(s -> candFiles.add(((FileSplit) s).path().toString()));
                    ListingResume resume = page1.resume();
                    while (resume != null) {
                        PlainActionFuture<SplitDiscoveryResult> nextFuture = new PlainActionFuture<>();
                        provider.discoverSplitsAsync(ctx.withResume(resume), io, nextFuture);
                        SplitDiscoveryResult next = nextFuture.actionGet(10, TimeUnit.SECONDS);
                        next.splits().forEach(s -> candFiles.add(((FileSplit) s).path().toString()));
                        resume = next.resume();
                    }
                } finally {
                    Releasables.close(coord);
                }
            }
            assertEquals(baseFiles, candFiles);
            assertEquals("zero-match must issue exactly 1 root listChildren", 1, candHarness.listChildrenRequests());
            assertEquals("zero-match must issue exactly 20 object LIST pages", 20, candHarness.listObjectPages());
            assertEquals(
                "total Phase-2 LISTs must equal 21 (matching BASE)",
                21,
                candHarness.listChildrenRequests() + candHarness.listObjectPages()
            );
            assertEquals(baseHarness.listChildrenRequests(), candHarness.listChildrenRequests());
            assertEquals(baseHarness.listObjectPages(), candHarness.listObjectPages());
        } finally {
            terminate(io);
        }
    }

    public void testCell1FlatControlledBoundAndNoBoundOracles() throws Exception {
        // Flat 2-level Hive shape: 10 years x 12 months x 20 files = 2,400 files, listPageSize=1000, concurrency=4.
        // With descent removed, every candidate uses the flat rail: zero inner listChildren calls,
        // controlled bound schedule pins exactly 6 Phase-2 LISTs (1 root + year=2026 + 4 started siblings -> 1+5=6),
        // and no-bound full drain pins exactly 11 Phase-2 LISTs (1 root + 10 years) with all 2,400 files.
        List<StorageEntry> files = new ArrayList<>(2_400);
        Set<String> expectedAll = new HashSet<>(2_400);
        for (int year = 2017; year <= 2026; year++) {
            for (int month = 1; month <= 12; month++) {
                for (int i = 0; i < 20; i++) {
                    String path = String.format(Locale.ROOT, "s3://bucket/logs/year=%d/month=%02d/part-%02d.parquet", year, month, i);
                    files.add(entry(path));
                    expectedAll.add(path);
                }
            }
        }
        String pattern = "s3://bucket/logs/**";
        Map<String, DataType> partTypes = Map.of("year", DataType.INTEGER, "month", DataType.INTEGER);
        PartitionSortKey flatKey = new PartitionSortKey(
            "year",
            DataType.INTEGER,
            false,
            false,
            List.of(new PartitionSortKey("month", DataType.INTEGER, false, false)),
            false,
            0
        );
        PartitionSortKey holdKey = new PartitionSortKey(
            "year",
            DataType.INTEGER,
            false,
            false,
            List.of(new PartitionSortKey("month", DataType.INTEGER, false, false)),
            true,
            10
        );
        Settings settings = Settings.builder()
            .put("esql.external.listing.max_objects", 10_000)
            .put("esql.external.max_concurrent_requests", 4)
            .build();
        ExecutorService io = Executors.newFixedThreadPool(4);
        try {
            // 1. Controlled bound schedule: force 4 speculative siblings (year=2025..2022) to enter
            // their first flat listObjectsPage before year>=2026 is certified (1 root + 5 flat = 6 LISTs).
            for (PartitionSortKey key : List.of(flatKey, holdKey)) {
                ListingWalkHarness baseHarness = new ListingWalkHarness(files, 1000);
                AtomicInteger innerListChildren = new AtomicInteger();
                AtomicInteger siblingsStarted = new AtomicInteger();
                CountDownLatch fourSiblingsStarted = new CountDownLatch(4);
                StorageProvider recording = new StorageProvider() {
                    @Override
                    public StorageIterator listObjects(StoragePath prefix, boolean recursive) throws IOException {
                        return baseHarness.listObjects(prefix, recursive);
                    }

                    @Override
                    public StorageChildren listChildren(StoragePath prefix, int limit) throws IOException {
                        if (prefix.toString().contains("year=")) {
                            innerListChildren.incrementAndGet();
                        }
                        return baseHarness.listChildren(prefix, limit);
                    }

                    @Override
                    public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token)
                        throws IOException {
                        String p = dir.toString();
                        if (p.contains("year=") && p.contains("year=2026") == false && token == null) {
                            siblingsStarted.incrementAndGet();
                            fourSiblingsStarted.countDown();
                        }
                        return baseHarness.listObjectsPage(dir, namePrefix, recursive, token);
                    }

                    @Override
                    public boolean listsInKeyOrder() {
                        return baseHarness.listsInKeyOrder();
                    }

                    @Override
                    public boolean supportsDurableContinuation() {
                        return baseHarness.supportsDurableContinuation();
                    }

                    @Override
                    public StorageObject newObject(StoragePath path) {
                        return baseHarness.newObject(path);
                    }

                    @Override
                    public StorageObject newObject(StoragePath path, long length) {
                        return baseHarness.newObject(path, length);
                    }

                    @Override
                    public StorageObject newObject(StoragePath path, long length, java.time.Instant lm) {
                        return baseHarness.newObject(path, length, lm);
                    }

                    @Override
                    public boolean exists(StoragePath path) {
                        return baseHarness.exists(path);
                    }

                    @Override
                    public List<String> supportedSchemes() {
                        return baseHarness.supportedSchemes();
                    }

                    @Override
                    public void close() {}
                };
                SharedNumericThreshold.Supplier numSupplier = new SharedNumericThreshold.Supplier(false, false);
                SharedNumericThreshold channel = numSupplier.get();
                try (StorageProviderRegistry registry = registry(recording, settings)) {
                    FileSplitProvider provider = new FileSplitProvider(
                        FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                        new DecompressionCodecRegistry(),
                        registry,
                        stubParquetFormatRegistry(200L),
                        settings,
                        EsExecutors.DIRECT_EXECUTOR_SERVICE
                    );
                    SplitDiscoveryContext ctx = pagedContextFor(pattern, partTypes, List.of(), PARQUET_FFW).withPartitionSortKey(key);
                    PlainActionFuture<SplitDiscoveryResult> f1 = new PlainActionFuture<>();
                    provider.discoverSplitsAsync(ctx, io, f1);
                    SplitDiscoveryResult p1 = f1.actionGet(10, TimeUnit.SECONDS);
                    FileSplitProvider.SlotListingCoordinator coord = (FileSplitProvider.SlotListingCoordinator) p1.resume().fanOut();
                    try {
                        coord.setThresholdSupplier(() -> new DynamicThreshold("year", ElementType.INT, false, false, channel));
                        if (key.holdEligible()) {
                            // Release hold so the same 4-sibling launch schedule is exercised on the hold-enabled arm.
                            coord.releasePageOneHold();
                        }
                        awaitQuietly(fourSiblingsStarted);
                        channel.offer(2026L);
                        Set<String> seen = new HashSet<>();
                        p1.splits().forEach(s -> seen.add(((FileSplit) s).path().toString()));
                        ListingResume resume = p1.resume();
                        while (resume != null) {
                            PlainActionFuture<SplitDiscoveryResult> fn = new PlainActionFuture<>();
                            provider.discoverSplitsAsync(ctx.withResume(resume), io, fn);
                            SplitDiscoveryResult pn = fn.actionGet(10, TimeUnit.SECONDS);
                            pn.splits().forEach(s -> seen.add(((FileSplit) s).path().toString()));
                            resume = pn.resume();
                        }
                        assertEquals(
                            "every year=2026 file must be returned",
                            240,
                            seen.stream().filter(s -> s.contains("year=2026")).count()
                        );
                    } finally {
                        Releasables.close(coord);
                    }
                }
                assertEquals("zero inner listChildren calls allowed on flat rail", 0, innerListChildren.get());
                assertEquals("exactly 1 root listChildren", 1, baseHarness.listChildrenRequests());
                assertEquals("4 speculative siblings must each issue 1 flat LIST", 4, siblingsStarted.get());
                assertEquals(
                    "controlled flat schedule must issue 5 object LISTs (year=2026 + 4 siblings)",
                    5,
                    baseHarness.listObjectPages()
                );
                assertEquals(
                    "controlled flat schedule total must equal 6 Phase-2 LISTs",
                    6,
                    baseHarness.listChildrenRequests() + baseHarness.listObjectPages()
                );
            }

            // 2. No-bound full drain: 1 root listChildren + 10 year object LISTs = 11 Phase-2 LISTs, all 2,400 files.
            ListingWalkHarness fullHarness = new ListingWalkHarness(files, 1000);
            Set<String> drained = drainAllFiles(fullHarness, pattern, partTypes, holdKey, List.of(), PARQUET_FFW, settings, io);
            assertEquals("no-bound full drain must return every file", expectedAll, drained);
            assertEquals("no-bound full drain must issue exactly 1 root listChildren", 1, fullHarness.listChildrenRequests());
            assertEquals("no-bound full drain must issue exactly 10 year object LISTs", 10, fullHarness.listObjectPages());
            assertEquals(
                "no-bound full drain total must equal 11 Phase-2 LISTs",
                11,
                fullHarness.listChildrenRequests() + fullHarness.listObjectPages()
            );
        } finally {
            terminate(io);
        }
    }

    private static final class AccountingPlanningMemory implements PlanningMemory {
        private final long limitBytes;
        private final AtomicLong liveBytes = new AtomicLong();
        private final AtomicLong peakBytes = new AtomicLong();
        private volatile @Nullable AtomicBoolean failOnceWhen;
        private volatile @Nullable CountDownLatch trippedLatch;

        AccountingPlanningMemory(long limitBytes) {
            this.limitBytes = limitBytes;
        }

        void setFailOnceWhen(AtomicBoolean armed, CountDownLatch trippedLatch) {
            this.failOnceWhen = armed;
            this.trippedLatch = trippedLatch;
        }

        long liveBytes() {
            return liveBytes.get();
        }

        long peakBytes() {
            return peakBytes.get();
        }

        @Override
        public void reserve(long bytes) {
            if (bytes <= 0) {
                return;
            }
            AtomicBoolean armed = this.failOnceWhen;
            if (armed != null && armed.compareAndSet(true, false)) {
                CountDownLatch latch = this.trippedLatch;
                if (latch != null) {
                    latch.countDown();
                }
                throw new CircuitBreakingException("injected speculative reservation trip", bytes, 0, CircuitBreaker.Durability.TRANSIENT);
            }
            long next = liveBytes.addAndGet(bytes);
            if (next > limitBytes) {
                liveBytes.addAndGet(-bytes);
                throw new CircuitBreakingException("planning memory limit exceeded", next, limitBytes, CircuitBreaker.Durability.TRANSIENT);
            }
            peakBytes.accumulateAndGet(next, Math::max);
        }

        @Override
        public Releasable reservePage(long bytes) {
            reserve(bytes);
            AtomicBoolean released = new AtomicBoolean();
            return () -> {
                if (bytes > 0 && released.compareAndSet(false, true)) {
                    liveBytes.addAndGet(-bytes);
                }
            };
        }
    }

    private Set<String> drainAllFiles(
        ListingWalkHarness harness,
        String pattern,
        Map<String, DataType> partTypes,
        @Nullable PartitionSortKey key,
        List<Expression> hints,
        Map<String, Object> cfg,
        Settings settings,
        ExecutorService io
    ) throws Exception {
        Set<String> seen = new HashSet<>();
        try (StorageProviderRegistry registry = registry(harness, settings)) {
            FileSplitProvider provider = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                new DecompressionCodecRegistry(),
                registry,
                stubParquetFormatRegistry(10L),
                settings,
                EsExecutors.DIRECT_EXECUTOR_SERVICE
            );
            SplitDiscoveryContext ctx = pagedContextFor(pattern, partTypes, hints, cfg).withPartitionSortKey(key);
            PlainActionFuture<SplitDiscoveryResult> page1Future = new PlainActionFuture<>();
            provider.discoverSplitsAsync(ctx, io, page1Future);
            SplitDiscoveryResult page = page1Future.actionGet(10, TimeUnit.SECONDS);
            page.splits().forEach(s -> seen.add(((FileSplit) s).path().toString()));
            ListingResume resume = page.resume();
            while (resume != null) {
                PlainActionFuture<SplitDiscoveryResult> nextFuture = new PlainActionFuture<>();
                provider.discoverSplitsAsync(ctx.withResume(resume), io, nextFuture);
                SplitDiscoveryResult next = nextFuture.actionGet(10, TimeUnit.SECONDS);
                next.splits().forEach(s -> seen.add(((FileSplit) s).path().toString()));
                resume = next.resume();
            }
        }
        return seen;
    }

    private static final class RecordingSplitProvider implements SplitProvider {
        SplitDiscoveryContext lastContext;

        @Override
        public SplitDiscoveryResult discoverSplits(SplitDiscoveryContext context) {
            this.lastContext = context;
            return SplitDiscoveryResult.EMPTY;
        }
    }
}
