/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.analysis.Analyzer;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.DatasetFieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasource.csv.CsvFormatOptions;
import org.elasticsearch.xpack.esql.datasource.csv.CsvFormatReader;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.glob.ListingWalkHarness;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceFactory;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;
import org.elasticsearch.xpack.esql.datasources.spi.SplitProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.containsString;

public class FileSplitProviderPruningTests extends ESTestCase {

    private static final Source SRC = Source.EMPTY;
    private static final String CSV_PATTERN = "s3://bucket/logs/" + "**/*.csv";
    private static final Map<String, Object> SAFE_SKIP_ROW = Map.of("error_mode", "skip_row");
    private static final BlockFactory BLOCK_FACTORY = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(NoopCircuitBreaker.INSTANCE)
        .build();

    private static FieldAttribute fieldAttr(String name, DataType type) {
        return new FieldAttribute(SRC, name, new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
    }

    private static ReferenceAttribute refAttr(String name, DataType type) {
        return Analyzer.datasetFieldAsAttribute(SRC, DatasetField.value(name, type, true));
    }

    private static FieldAttribute fieldAttr(String name, DataType type, NameId id, Nullability nullability) {
        return new FieldAttribute(
            SRC,
            null,
            null,
            name,
            new EsField(name, type, Map.of(), nullability != Nullability.FALSE, EsField.TimeSeriesFieldType.NONE),
            nullability,
            id,
            false
        );
    }

    private static FileList hiveFileList(String pattern, String key, DataType type, List<StoragePath> paths, List<Object> values) {
        List<StorageEntry> entries = new ArrayList<>(paths.size());
        Map<StoragePath, Map<String, Object>> partValues = new HashMap<>();
        for (int i = 0; i < paths.size(); i++) {
            StoragePath path = paths.get(i);
            entries.add(new StorageEntry(path, 100, Instant.EPOCH));
            Object v = values.get(i);
            partValues.put(path, v == null ? Map.of() : Map.of(key, v));
        }
        return GlobExpander.fileListOf(entries, pattern, new PartitionMetadata(Map.of(key, type), partValues));
    }

    private static List<StoragePath> discoverPaths(
        FileSplitProvider provider,
        FileList fileList,
        List<Attribute> attrs,
        Map<String, Object> config,
        List<Expression> hints
    ) {
        return discoverPaths(provider, "csv", fileList, attrs, config, DeclaredReadSpec.NONE, hints);
    }

    private static List<StoragePath> discoverPaths(
        FileSplitProvider provider,
        String sourceType,
        FileList fileList,
        List<Attribute> attrs,
        Map<String, Object> config,
        DeclaredReadSpec spec,
        List<Expression> hints
    ) {
        ExternalSourceExec exec = new ExternalSourceExec(
            SRC,
            fileList.originalPattern(),
            sourceType,
            attrs,
            config,
            Map.of(),
            null,
            List.of(),
            FormatReader.NO_LIMIT,
            null,
            fileList,
            Map.of(),
            List.of(),
            null,
            spec
        ).withPruningConditions(hints);
        ExternalSourceFactory stubFactory = new ExternalSourceFactory() {
            @Override
            public String type() {
                return sourceType;
            }

            @Override
            public boolean canHandle(String location) {
                return true;
            }

            @Override
            public SourceMetadata resolveMetadata(String location, Map<String, Object> cfg) {
                return null;
            }

            @Override
            public void validateConfig(String location, Map<String, Object> cfg) {}

            @Override
            public SplitProvider splitProvider() {
                return provider;
            }
        };
        return ((ExternalSourceExec) SplitDiscoveryPhase.resolveExternalSplits(exec, Map.of(sourceType, stubFactory))).splits()
            .stream()
            .map(s -> ((FileSplit) s).path())
            .toList();
    }

    public void testHivePruningDefaultPartitionTypedValuesAndRefusals() {
        FileSplitProvider provider = new FileSplitProvider();

        StoragePath p2024 = StoragePath.of("s3://bucket/logs/year=2024/a.csv");
        StoragePath p2025 = StoragePath.of("s3://bucket/logs/year=2025/b.csv");
        StoragePath defaultPath = StoragePath.of("s3://bucket/logs/default.csv");
        FileList yearFiles = hiveFileList(
            CSV_PATTERN,
            "year",
            DataType.INTEGER,
            List.of(p2024, p2025, defaultPath),
            Arrays.asList(2024, 2025, null)
        );

        ReferenceAttribute year = refAttr("year", DataType.INTEGER);
        ReferenceAttribute v = refAttr("v", DataType.INTEGER);
        Attribute metaAttr = new ExternalMetadataAttribute(SRC, "_file.name", DataType.KEYWORD);
        Expression eq2024 = new Equals(SRC, year, new Literal(SRC, 2024, DataType.INTEGER));

        // Positive: disjoint year=2025 pruned; matching year=2024 and null default partition both survive.
        assertEquals(List.of(p2024, defaultPath), discoverPaths(provider, yearFiles, List.of(year, v), SAFE_SKIP_ROW, List.of(eq2024)));

        // Typed INTEGER partition: month=6 and month=06 match integer 6; month=7 is pruned; KEYWORD mismatch declines.
        StoragePath m6 = StoragePath.of("s3://bucket/logs/month=6/a.csv");
        StoragePath m06 = StoragePath.of("s3://bucket/logs/month=06/b.csv");
        StoragePath m7 = StoragePath.of("s3://bucket/logs/month=7/c.csv");
        FileList monthFiles = hiveFileList(CSV_PATTERN, "month", DataType.INTEGER, List.of(m6, m06, m7), List.of(6, 6, 7));
        ReferenceAttribute monthInt = refAttr("month", DataType.INTEGER);
        ReferenceAttribute monthKw = refAttr("month", DataType.KEYWORD);
        assertEquals(
            List.of(m6, m06),
            discoverPaths(
                provider,
                monthFiles,
                List.of(monthInt, v),
                SAFE_SKIP_ROW,
                List.of(new Equals(SRC, monthInt, new Literal(SRC, 6, DataType.INTEGER)))
            )
        );
        assertEquals(
            List.of(m6, m06, m7),
            discoverPaths(
                provider,
                monthFiles,
                List.of(monthKw, v),
                SAFE_SKIP_ROW,
                List.of(new Equals(SRC, monthKw, new Literal(SRC, new BytesRef("6"), DataType.KEYWORD)))
            )
        );

        // Refusal matrix: physical non-partition column, metadata column, renamed partition column.
        for (Expression badHint : List.of(
            new Equals(SRC, v, new Literal(SRC, 1, DataType.INTEGER)),
            new Equals(SRC, metaAttr, new Literal(SRC, new BytesRef("a.csv"), DataType.KEYWORD))
        )) {
            assertEquals(
                List.of(p2024, p2025, defaultPath),
                discoverPaths(provider, yearFiles, List.of(year, v, metaAttr), SAFE_SKIP_ROW, List.of(badHint))
            );
        }
        DeclaredReadSpec renamed = new DeclaredReadSpec(Map.of("year", "yr"), Map.of(), Set.of(), SchemaProvenance.DECLARED);
        assertEquals(
            List.of(p2024, p2025, defaultPath),
            discoverPaths(provider, "csv", yearFiles, List.of(year, v), SAFE_SKIP_ROW, renamed, List.of(eq2024))
        );
    }

    public void testFilterHintsIsolationCacheReuseAndActivePagedContinuation() throws Exception {
        StoragePath p2024 = StoragePath.of("s3://bucket/logs/year=2024/a.csv");
        StoragePath p2025 = StoragePath.of("s3://bucket/logs/year=2025/b.csv");
        StorageEntry e2024 = new StorageEntry(p2024, 100, Instant.EPOCH);
        StorageEntry e2025 = new StorageEntry(p2025, 100, Instant.EPOCH);
        ListingWalkHarness harness = new ListingWalkHarness(List.of(e2024, e2025), 1);
        StorageProviderRegistry storageRegistry = new StorageProviderRegistry(Settings.EMPTY);
        storageRegistry.registerFactory("s3", StorageProviderFactory.noConfigKeys(() -> harness));
        try (storageRegistry; ExternalSourceCacheService cache = new ExternalSourceCacheService(Settings.EMPTY)) {
            DatasetListingService listingService = new DatasetListingService(Settings.EMPTY, cache, null, null, null);
            FileSplitProvider provider = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                new DecompressionCodecRegistry(),
                storageRegistry,
                null,
                Settings.EMPTY,
                null,
                listingService,
                null
            );

            FieldAttribute year = fieldAttr("year", DataType.INTEGER);
            Expression eq2024 = new Equals(SRC, year, new Literal(SRC, 2024, DataType.INTEGER));
            Expression eq2025 = new Equals(SRC, year, new Literal(SRC, 2025, DataType.INTEGER));
            ExternalSchema schema = new ExternalSchema(ExternalSchema.fieldsOf(List.of(year)));
            PartitionMetadata yearMeta = new PartitionMetadata(Map.of("year", DataType.INTEGER), Map.of());
            FileList truncated = GlobExpander.truncatedFileListOf(List.of(e2024), CSV_PATTERN, yearMeta);

            SplitDiscoveryContext ctx2024 = discoveryCtx(schema, truncated, yearMeta, Map.of(), false, List.of(eq2024));
            assertTrue("ordinary filterHints must stay empty", ctx2024.filterHints().isEmpty());
            assertEquals(List.of(p2024), splitPaths(provider.discoverSplits(ctx2024)));
            int eagerRequests = harness.listObjectsRequests();
            assertEquals(1, eagerRequests);

            // Disjoint pruning hint reuses the exact cached raw listing (zero extra LIST calls).
            SplitDiscoveryContext ctx2025 = discoveryCtx(schema, truncated, yearMeta, Map.of(), false, List.of(eq2025));
            assertEquals(List.of(p2025), splitPaths(provider.discoverSplits(ctx2025)));
            assertEquals("listing cache must be reused across disjoint pruning hints", eagerRequests, harness.listObjectsRequests());

            // Active paged listing (uncached so warm listing cache does not short-circuit page 1):
            // page 1 (year=2024) is pruned with non-null resume; refilling yields year=2025.
            FileSplitProvider coldPagedProvider = new FileSplitProvider(
                FileSplitProvider.DEFAULT_TARGET_SPLIT_SIZE,
                new DecompressionCodecRegistry(),
                storageRegistry,
                null,
                Settings.EMPTY,
                null,
                new DatasetListingService(Settings.EMPTY, null, null, null, null),
                null
            );
            Map<String, Object> ffwConfig = Map.of("schema_resolution", "first_file_wins");
            SplitDiscoveryContext pagedPruned = discoveryCtx(schema, FileList.EMPTY, yearMeta, ffwConfig, true, List.of(eq2025));
            assertTrue(coldPagedProvider.listingShapeAllowsPaging(pagedPruned));
            SplitDiscoveryResult page1 = coldPagedProvider.discoverSplits(pagedPruned);
            assertNotNull("paged listing must return resume token on page 1", page1.resume());
            assertTrue("page 1 year=2024 must be pruned by attached hint", page1.splits().isEmpty());
            assertEquals(List.of(p2025), splitPaths(coldPagedProvider.discoverSplits(pagedPruned.withResume(page1.resume()))));

            // Control: without pruning hints, page 1 keeps year=2024.
            SplitDiscoveryContext pagedNoHints = discoveryCtx(schema, FileList.EMPTY, yearMeta, ffwConfig, true, List.of());
            assertEquals(List.of(p2024), splitPaths(coldPagedProvider.discoverSplits(pagedNoHints)));
        }
    }

    public void testHintExcludedFileSkippedUnderStrictAndLenientWhileKeptFileSurfacesReadError() throws Exception {
        StoragePath validPath = StoragePath.of("s3://bucket/logs/year=2024/a.csv");
        StoragePath malformedPath = StoragePath.of("s3://bucket/logs/year=2025/b.csv");
        Map<StoragePath, byte[]> contents = Map.of(
            validPath,
            "a,b\n1,2\n".getBytes(StandardCharsets.UTF_8),
            malformedPath,
            "a,b\n2,3\n4,\"unclosed\n".getBytes(StandardCharsets.UTF_8)
        );
        FileList files = hiveFileList(CSV_PATTERN, "year", DataType.INTEGER, List.of(validPath, malformedPath), List.of(2024, 2025));

        FieldAttribute a = fieldAttr("a", DataType.LONG);
        FieldAttribute b = fieldAttr("b", DataType.LONG);
        FieldAttribute year = fieldAttr("year", DataType.INTEGER);
        Expression eq2024 = new Equals(SRC, year, new Literal(SRC, 2024, DataType.INTEGER));
        Expression eq2025 = new Equals(SRC, year, new Literal(SRC, 2025, DataType.INTEGER));
        FileSplitProvider provider = new FileSplitProvider();
        try (CsvFormatReader csvReader = new CsvFormatReader(BLOCK_FACTORY, CsvFormatOptions.DEFAULT, "csv", List.of(".csv"))) {
            for (Map<String, Object> cfg : List.<Map<String, Object>>of(Map.of(), SAFE_SKIP_ROW)) {
                ErrorPolicy policy = ErrorPolicy.fromConfig(cfg, ErrorPolicy.STRICT);

                // Disjoint malformed partition is skipped under both STRICT and skip_row, so its error is not reported.
                List<StoragePath> keptValid = discoverPaths(provider, files, List.of(a, b, year), cfg, List.of(eq2024));
                assertEquals(List.of(validPath), keptValid);
                assertEquals(1, drainCsv(csvReader, contents, keptValid, policy));

                // When kept by the hint, the malformed file still surfaces its own read error.
                List<StoragePath> keptMalformed = discoverPaths(provider, files, List.of(a, b, year), cfg, List.of(eq2025));
                assertEquals(List.of(malformedPath), keptMalformed);
                Exception readErr = expectThrows(Exception.class, () -> drainCsv(csvReader, contents, keptMalformed, policy));
                assertThat(readErr.getMessage(), containsString("multiline_fields"));
            }
        }
    }

    public void testBindingRequiresCurrentFieldWithIdTypeAndProvenance() {
        StoragePath p2024 = StoragePath.of("s3://bucket/logs/year=2024/a.csv");
        StoragePath p2025 = StoragePath.of("s3://bucket/logs/year=2025/b.csv");
        FileList fileList = hiveFileList(CSV_PATTERN, "year", DataType.INTEGER, List.of(p2024, p2025), List.of(2024, 2025));
        FileSplitProvider provider = new FileSplitProvider();
        FieldAttribute year = fieldAttr("year", DataType.INTEGER);
        Expression eq2024 = new Equals(SRC, year, new Literal(SRC, 2024, DataType.INTEGER));

        // 1. Rebound current FieldAttribute (same NameId/type/physical name, different nullability) -> rebound and pruned.
        FieldAttribute currentYear = fieldAttr("year", DataType.INTEGER, year.id(), Nullability.FALSE);
        List<Expression> rebound = SplitDiscoveryPhase.boundPruningConditions(List.of(eq2024), List.of(currentYear));
        assertEquals(1, rebound.size());
        assertEquals(currentYear, rebound.getFirst().references().iterator().next());
        assertEquals(List.of(p2024), discoverPaths(provider, fileList, List.of(currentYear), SAFE_SKIP_ROW, List.of(eq2024)));

        // 2. Refusal matrix: empty output, stale NameId, ReferenceAttribute, ExternalMetadataAttribute, different physical name, same-ID
        // retyped.
        assertTrue(SplitDiscoveryPhase.boundPruningConditions(List.of(eq2024), List.of()).isEmpty());
        for (Attribute badOut : List.<Attribute>of(
            fieldAttr("year", DataType.INTEGER),
            new ReferenceAttribute(SRC, null, "year", DataType.INTEGER, Nullability.TRUE, year.id(), false),
            new ExternalMetadataAttribute(SRC, "year", DataType.INTEGER, Nullability.TRUE, year.id(), false),
            fieldAttr("other_year", DataType.INTEGER, year.id(), Nullability.TRUE),
            fieldAttr("year", DataType.LONG, year.id(), Nullability.TRUE)
        )) {
            assertTrue("Must decline " + badOut, SplitDiscoveryPhase.boundPruningConditions(List.of(eq2024), List.of(badOut)).isEmpty());
            assertEquals(List.of(p2024, p2025), discoverPaths(provider, fileList, List.of(badOut), SAFE_SKIP_ROW, List.of(eq2024)));
        }
    }

    public void testAnalyzerBuiltReferenceAttributesPruneHiveAndEnforceBindingProvenance() {
        StoragePath p2024 = StoragePath.of("s3://bucket/logs/year=2024/a.csv");
        StoragePath p2025 = StoragePath.of("s3://bucket/logs/year=2025/b.csv");
        StoragePath defaultPath = StoragePath.of("s3://bucket/logs/default.csv");
        FileList yearFiles = hiveFileList(
            CSV_PATTERN,
            "year",
            DataType.INTEGER,
            List.of(p2024, p2025, defaultPath),
            Arrays.asList(2024, 2025, null)
        );
        FileSplitProvider provider = new FileSplitProvider();
        ReferenceAttribute year = refAttr("year", DataType.INTEGER);
        ReferenceAttribute v = refAttr("v", DataType.INTEGER);
        Expression eq2024 = new Equals(SRC, year, new Literal(SRC, 2024, DataType.INTEGER));

        // Real analyzed external sources emit a dataset column via Analyzer.datasetFieldAsAttribute, which carries its field.
        assertEquals(DatasetFieldAttribute.class, year.getClass());
        assertEquals(List.of(p2024, defaultPath), discoverPaths(provider, yearFiles, List.of(year, v), SAFE_SKIP_ROW, List.of(eq2024)));

        // Rebound ReferenceAttribute (same NameId/type/name, different nullability) -> rebound and pruned. The output is the
        // plain reference a column is on a plan read back from the wire, and the condition still names the column with its field.
        ReferenceAttribute currentYear = new ReferenceAttribute(SRC, null, "year", DataType.INTEGER, Nullability.FALSE, year.id(), false);
        List<Expression> rebound = SplitDiscoveryPhase.boundPruningConditions(List.of(eq2024), List.of(currentYear));
        assertEquals(1, rebound.size());
        assertEquals(currentYear, rebound.getFirst().references().iterator().next());
        assertSame(currentYear, rebound.getFirst().references().iterator().next());

        // The other way round, and both sides read back: each binds and prunes the same.
        Expression plainEq2024 = new Equals(SRC, currentYear, new Literal(SRC, 2024, DataType.INTEGER));
        for (List<Attribute> output : List.<List<Attribute>>of(List.of(year, v), List.of(currentYear, v))) {
            List<Expression> bound = SplitDiscoveryPhase.boundPruningConditions(List.of(plainEq2024), output);
            assertEquals(1, bound.size());
            assertSame(output.getFirst(), bound.getFirst().references().iterator().next());
            assertEquals(List.of(p2024, defaultPath), discoverPaths(provider, yearFiles, output, SAFE_SKIP_ROW, List.of(plainEq2024)));
        }
        assertEquals(
            List.of(p2024, defaultPath),
            discoverPaths(provider, yearFiles, List.of(currentYear, v), SAFE_SKIP_ROW, List.of(eq2024))
        );

        // Refusal matrix for ReferenceAttribute provenance mismatches.
        for (Attribute badOut : List.<Attribute>of(
            refAttr("year", DataType.INTEGER),
            fieldAttr("year", DataType.INTEGER, year.id(), Nullability.TRUE),
            new ExternalMetadataAttribute(SRC, "year", DataType.INTEGER, Nullability.TRUE, year.id(), false),
            new ReferenceAttribute(SRC, null, "other_year", DataType.INTEGER, Nullability.TRUE, year.id(), false),
            new ReferenceAttribute(SRC, null, "year", DataType.LONG, Nullability.TRUE, year.id(), false),
            new ReferenceAttribute(SRC, null, "year", DataType.INTEGER, Nullability.TRUE, year.id(), true),
            new ReferenceAttribute(SRC, "t", "year", DataType.INTEGER, Nullability.TRUE, year.id(), false),
            new ReferenceAttribute(SRC, null, "year", DataType.INTEGER, Nullability.TRUE, year.id(), false, "standard")
        )) {
            assertTrue("Must decline " + badOut, SplitDiscoveryPhase.boundPruningConditions(List.of(eq2024), List.of(badOut)).isEmpty());
            assertEquals(
                List.of(p2024, p2025, defaultPath),
                discoverPaths(provider, yearFiles, List.of(badOut), SAFE_SKIP_ROW, List.of(eq2024))
            );
        }
    }

    /** A condition on a list column binds like one on any other column. */
    public void testConditionOnAListColumnIsBound() {
        DatasetField field = DatasetField.list("answers", true, DatasetField.value("e", DataType.KEYWORD, true));
        ReferenceAttribute answers = Analyzer.datasetFieldAsAttribute(SRC, field);
        List<Expression> conditions = List.of(new IsNull(SRC, answers));
        assertEquals(conditions, SplitDiscoveryPhase.boundPruningConditions(conditions, List.of(refAttr("v", DataType.INTEGER), answers)));
    }

    private static SplitDiscoveryContext discoveryCtx(
        ExternalSchema schema,
        FileList fileList,
        PartitionMetadata partitionMeta,
        Map<String, Object> config,
        boolean paged,
        List<Expression> filePruningHints
    ) {
        return new SplitDiscoveryContext(
            new SimpleSourceMetadata(List.of(DatasetField.value("year", DataType.INTEGER, true)), "csv", CSV_PATTERN),
            fileList,
            Map.of(),
            config,
            partitionMeta,
            List.of(),
            schema,
            null,
            SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
            () -> false,
            DeclaredReadSpec.NONE,
            Set.of(),
            null,
            FormatReader.NO_LIMIT,
            null,
            1,
            TransportVersion.current(),
            false,
            null,
            paged,
            false,
            filePruningHints
        );
    }

    private static int drainCsv(CsvFormatReader reader, Map<StoragePath, byte[]> contents, List<StoragePath> paths, ErrorPolicy policy)
        throws IOException {
        int rows = 0;
        FormatReadContext readContext = FormatReadContext.builder()
            .firstSplit(true)
            .recordAligned(true)
            .batchSize(16)
            .errorPolicy(policy)
            .build();
        for (StoragePath path : paths) {
            byte[] bytes = contents.get(path);
            StorageObject object = new ByteArrayStorageObject(path, bytes, 0, bytes.length);
            try (CloseableIterator<Page> it = reader.read(object, readContext)) {
                while (it.hasNext()) {
                    try (Page page = it.next()) {
                        rows += page.getPositionCount();
                    }
                }
            }
        }
        return rows;
    }

    private static List<StoragePath> splitPaths(SplitDiscoveryResult result) {
        return result.splits().stream().map(s -> ((FileSplit) s).path()).distinct().toList();
    }
}
