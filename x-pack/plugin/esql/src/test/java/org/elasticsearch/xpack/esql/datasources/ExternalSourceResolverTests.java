/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.metadata.DatasetFieldMapping;
import org.elasticsearch.cluster.metadata.DatasetMapping;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.ThreadCpuTimer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Predicates;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.indices.breaker.CircuitBreakerMetrics;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.telemetry.metric.LongCounter;
import org.elasticsearch.telemetry.metric.LongHistogram;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.xpack.encryption.spi.EncryptionService;
import org.elasticsearch.xpack.esql.action.EsqlExecutionInfo;
import org.elasticsearch.xpack.esql.action.ExternalPlanningReservation;
import org.elasticsearch.xpack.esql.action.PlanningCpuTracker;
import org.elasticsearch.xpack.esql.capabilities.ConfigurationAware;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasource.csv.CsvFormatReader;
import org.elasticsearch.xpack.esql.datasource.ndjson.NdJsonFormatReader;
import org.elasticsearch.xpack.esql.datasources.cache.DatasetAggregateKey;
import org.elasticsearch.xpack.esql.datasources.cache.DatasetIdentity;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStats;
import org.elasticsearch.xpack.esql.datasources.cache.FileMetadataCacheKey;
import org.elasticsearch.xpack.esql.datasources.cache.ListingCacheKey;
import org.elasticsearch.xpack.esql.datasources.cache.ReadConfigFingerprint;
import org.elasticsearch.xpack.esql.datasources.cache.SchemaCacheEntry;
import org.elasticsearch.xpack.esql.datasources.cache.SchemaCacheKey;
import org.elasticsearch.xpack.esql.datasources.cache.TestDatasetIdentities;
import org.elasticsearch.xpack.esql.datasources.glob.ExclusionConfig;
import org.elasticsearch.xpack.esql.datasources.glob.FileOrderConfig;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.glob.ListingExtents;
import org.elasticsearch.xpack.esql.datasources.glob.PlanningMemory;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractMeteredStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.AggregatePushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.DecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalCredentialsExpiredException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException.Condition;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalObjectChangedException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalUnavailableException;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReaderFactory;
import org.elasticsearch.xpack.esql.datasources.spi.FormatSpec;
import org.elasticsearch.xpack.esql.datasources.spi.HeapEstimates;
import org.elasticsearch.xpack.esql.datasources.spi.ListingHint;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceStatistics;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.expression.function.UnresolvedFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDatetime;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;
import org.junit.Before;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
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
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.function.IntSupplier;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.IntStream;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.datasetColumn;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests for {@link ExternalSourceResolver} multi-file schema resolution behavior.
 * <p>
 * Multi-file globs route through two distinct code paths inside
 * {@code resolveMultiFileSource}: a {@code FIRST_FILE_WINS} fast path that reads only the
 * listing's first file ({@code path(0)}) and pins that schema for every file, and a reconciliation path
 * (shared by {@code UNION_BY_NAME} and {@code STRICT}) that reads every file's metadata
 * up front and merges/validates schemas. Tests that exercise behavior invariant across
 * the two paths are parameterized over {@link #MULTI_FILE_STRATEGIES} so every CI run
 * walks both code paths; tests that lock down path-specific contracts (anchor schema
 * pinning, file count enrichment, stats-partial flag) stay path-scoped.
 */
public class ExternalSourceResolverTests extends ESTestCase {

    /**
     * Resolves one read per path, for a test that holds a path and the configuration it is read under.
     * <p>
     * A plan cannot use this shape. Two relations can read one path under two configurations, which is two reads and
     * two resolutions, and a path-keyed call can only express one of them -- so production resolves through
     * {@link ExternalSourceResolver#resolve} with the reads its relations denote, and this lifting lives here.
     */
    private static void resolvePaths(
        ExternalSourceResolver resolver,
        List<String> paths,
        Map<String, Map<String, Object>> pathConfigs,
        ActionListener<ExternalSourceResolution> listener
    ) {
        resolvePaths(resolver, paths, pathConfigs, null, null, null, null, listener);
    }

    /** As {@link #resolvePaths(ExternalSourceResolver, List, Map, ActionListener)}, with declared mappings and the eager-stats set. */
    private static void resolvePaths(
        ExternalSourceResolver resolver,
        List<String> paths,
        Map<String, Map<String, Object>> pathConfigs,
        Map<String, List<PartitionFilterHintExtractor.PartitionFilterHint>> filterHints,
        Map<String, DatasetMapping> declaredMappings,
        Set<String> pathsRequiringStats,
        ActionListener<ExternalSourceResolution> listener
    ) {
        resolvePaths(resolver, paths, pathConfigs, filterHints, declaredMappings, pathsRequiringStats, null, listener);
    }

    /** As {@link #resolvePaths(ExternalSourceResolver, List, Map, ActionListener)}, also naming the paths whose rows the query discards. */
    private static void resolvePaths(
        ExternalSourceResolver resolver,
        List<String> paths,
        Map<String, Map<String, Object>> pathConfigs,
        Map<String, List<PartitionFilterHintExtractor.PartitionFilterHint>> filterHints,
        Map<String, DatasetMapping> declaredMappings,
        Set<String> pathsRequiringStats,
        Set<String> pathsReadingNoRows,
        ActionListener<ExternalSourceResolution> listener
    ) {
        if (paths == null) {
            // A null path list is an empty resolution rather than a failure, which is what a caller with nothing
            // to resolve passes. Pinned by testNullPathListReturnsEmptyResolution.
            resolver.resolve(null, null, declaredMappings, null, null, null, false, listener);
            return;
        }
        List<ExternalSourceSpec> specs = new ArrayList<>(paths.size());
        // The demand sets are spec-keyed, so a path-keyed caller's sets are lifted the same way its paths are:
        // one path carries one configuration here, which is the premise this whole shape rests on.
        Set<ExternalSourceSpec> specsRequiringStats = pathsRequiringStats == null ? null : new HashSet<>();
        Set<ExternalSourceSpec> specsReadingNoRows = pathsReadingNoRows == null ? null : new HashSet<>();
        Map<ExternalSourceSpec, List<PartitionFilterHintExtractor.PartitionFilterHint>> specHints = filterHints == null
            ? null
            : new HashMap<>();
        for (String path : paths) {
            ExternalSourceSpec spec = new ExternalSourceSpec(path, pathConfigs.getOrDefault(path, Map.of()));
            specs.add(spec);
            if (specHints != null && filterHints.get(path) != null) {
                specHints.put(spec, filterHints.get(path));
            }
            if (specsRequiringStats != null && pathsRequiringStats.contains(path)) {
                specsRequiringStats.add(spec);
            }
            if (specsReadingNoRows != null && pathsReadingNoRows.contains(path)) {
                specsReadingNoRows.add(spec);
            }
        }
        resolver.resolve(specs, specHints, declaredMappings, specsRequiringStats, specsReadingNoRows, null, false, listener);
    }

    /**
     * The resolution of the <b>only</b> spec over {@code path}. A test knows the configuration it resolved under, so
     * it can ask by path; a plan cannot, and asks by {@link ExternalSourceSpec} through
     * {@link ExternalSourceResolution#resolvedSource}. Throws rather than guess when a path carries two specs.
     *
     * @throws IllegalStateException if more than one spec over {@code path} resolved
     */
    private static ExternalSourceResolution.ResolvedSource soleResolvedSource(ExternalSourceResolution resolution, String path) {
        ExternalSourceResolution.ResolvedSource found = null;
        for (Map.Entry<ExternalSourceSpec, ExternalSourceResolution.ResolvedSource> entry : resolution.resolved().entrySet()) {
            if (entry.getKey().path().equals(path)) {
                if (found != null) {
                    throw new IllegalStateException(
                        "path [" + path + "] was read more than one way; ask for a ResolvedSource by its ExternalSourceSpec"
                    );
                }
                found = entry.getValue();
            }
        }
        return found;
    }

    // _file.* columns are no longer auto-attached to the resolved schema (they are request-driven),
    // so the resolved-schema width assertions below count data columns + partition columns only.

    private static final EncryptionService ENCRYPTION_SERVICE = mock(EncryptionService.class);

    private BlockFactory blockFactory;

    @Before
    public void initBlockFactory() {
        blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    /**
     * Guards {@link ExternalSourceResolver#FILE_TYPED_FORMATS} — the hand-maintained classification of columnar
     * (self-typed) formats that gates all three columnar declaration rejects (format-on-columnar, strict type mismatch,
     * non-strict retype). The set has no SPI-derived source of truth yet (see the constant's TODO), so pin its exact
     * membership: dropping an entry silently disables the rejects for that format, and a new columnar reader must be
     * added here. A change to this set is a deliberate, reviewed test diff — not a silent drift.
     */
    public void testFileTypedFormatsGatesColumnarRejects() {
        assertEquals(Set.of(FormatNameResolver.FORMAT_PARQUET, "orc"), ExternalSourceResolver.FILE_TYPED_FORMATS);
        // Text formats parse into the declared type, so a declared format/retype IS honored — they must NOT be here.
        assertFalse(ExternalSourceResolver.FILE_TYPED_FORMATS.contains("csv"));
        assertFalse(ExternalSourceResolver.FILE_TYPED_FORMATS.contains("tsv"));
        assertFalse(ExternalSourceResolver.FILE_TYPED_FORMATS.contains("ndjson"));
    }

    /**
     * Pins {@link ExternalSourceResolver#COERCING_FILE_TYPED_FORMATS} — the columnar formats whose readers coerce a
     * declared type from the file's physical type (vs strict equality). It must be a subset of the file-typed set.
     */
    public void testCoercingFileTypedFormatsPinned() {
        assertEquals(Set.of(FormatNameResolver.FORMAT_PARQUET, "orc"), ExternalSourceResolver.COERCING_FILE_TYPED_FORMATS);
        assertTrue(ExternalSourceResolver.FILE_TYPED_FORMATS.containsAll(ExternalSourceResolver.COERCING_FILE_TYPED_FORMATS));
    }

    // ===== Declared date `format` on a columnar column (rejectUncoercibleFileTypedRetypes) =====

    /**
     * A declared date {@code format} on a NUMERIC physical column is legal: the format is that column's epoch unit /
     * parse dialect ({@code epoch_second} reads seconds). Covers every numeric physical the coercion admits, in both
     * the non-strict overlay and the strict path — the two resolution routes funnel through the one reject method, so
     * a regression in either would surface here. The read-VALUE half lives in {@code DeclaredTypeCoercionsTests} and
     * {@code FromDatasetIT}; this pins the resolver's admission.
     */
    public void testDeclaredDateFormatOnNumericColumnResolves() throws Exception {
        for (DataType numeric : List.of(DataType.LONG, DataType.INTEGER, DataType.UNSIGNED_LONG, DataType.DOUBLE)) {
            for (DatasetMapping.Dynamic dynamic : List.of(DatasetMapping.Dynamic.TRUE, DatasetMapping.Dynamic.FALSE)) {
                Map<String, DatasetFieldMapping> props = new LinkedHashMap<>();
                props.put("ts", DatasetFieldMapping.withFormat("date", "event_ts", "epoch_second"));
                ExternalSourceResolution resolution = resolveWithDeclaredMapping(List.of(attr("event_ts", numeric)), props, dynamic);
                assertNotNull(
                    "[format] on a [" + numeric.typeName() + "] physical must resolve (dynamic=" + dynamic + ")",
                    soleResolvedSource(resolution, DECLARED_GLOB)
                );
            }
        }
    }

    /**
     * A declared date {@code format} is still rejected where it could never apply. An already-temporal physical (an
     * annotated parquet TIMESTAMP infers as {@code datetime}) passes the preceding TYPE check as an identity coercion,
     * so it reaches — and must be caught by — the format check. The message names the two places a format does apply.
     */
    public void testDeclaredDateFormatOnTemporalColumnRejected() throws Exception {
        for (DatasetMapping.Dynamic dynamic : List.of(DatasetMapping.Dynamic.TRUE, DatasetMapping.Dynamic.FALSE)) {
            Map<String, DatasetFieldMapping> props = new LinkedHashMap<>();
            props.put("ts", DatasetFieldMapping.withFormat("date", "event_ts", "epoch_second"));
            Exception ex = expectThrows(
                Exception.class,
                () -> resolveWithDeclaredMapping(List.of(attr("event_ts", DataType.DATETIME)), props, dynamic)
            );
            Exception e = ex;
            assertThat(e.getMessage(), containsString("[format] on column [ts]"));
            assertThat(e.getMessage(), containsString("datetime"));
            assertThat(e.getMessage(), containsString("epoch unit"));
        }
    }

    /**
     * A boolean physical declared {@code date} never reaches the format check — it dies at the preceding TYPE check,
     * because no coercion boolean&rarr;date exists at all. Pins WHICH guard rejects it, so the two are not conflated.
     */
    public void testDeclaredDateOnBooleanColumnRejectedByTypeCheckNotFormatCheck() throws Exception {
        Map<String, DatasetFieldMapping> props = new LinkedHashMap<>();
        props.put("ts", DatasetFieldMapping.withFormat("date", "event_ts", "epoch_second"));
        Exception ex = expectThrows(
            Exception.class,
            () -> resolveWithDeclaredMapping(List.of(attr("event_ts", DataType.BOOLEAN)), props, DatasetMapping.Dynamic.TRUE)
        );
        Exception e = ex;
        assertThat(e.getMessage(), containsString("cannot be read from the file's type [boolean]"));
        assertThat("the type check fires first, not the format check", e.getMessage(), not(containsString("[format] on column")));
    }

    /**
     * Declared {@code @timestamp <- start, epoch_second} rescales footer extrema into millis on the
     * logical name and keeps counts. Assert the stats map — a cold scan can mask a dead overlay.
     */
    public void testDeclaredEpochSecondOverlayRescalesStatsMap() throws Exception {
        long rawMin = 1_763_596_800L;
        long rawMax = 1_763_597_100L;
        Map<String, Object> meta = resolveDeclaredEpochStats(
            DataType.LONG,
            DatasetFieldMapping.withFormat("date", "start", "epoch_second"),
            rawMin,
            rawMax,
            Map.of()
        );
        assertEquals(rawMin * 1_000L, meta.get(SourceStatisticsSerializer.columnMinKey("@timestamp")));
        assertEquals(rawMax * 1_000L, meta.get(SourceStatisticsSerializer.columnMaxKey("@timestamp")));
        assertEquals(12L, meta.get(SourceStatisticsSerializer.columnValueCountKey("@timestamp")));
        assertEquals(0L, meta.get(SourceStatisticsSerializer.columnNullCountKey("@timestamp")));
        assertNull(meta.get(SourceStatisticsSerializer.columnMinKey("start")));
        assertNull(meta.get(SourceStatisticsSerializer.columnMinUnservableKey("@timestamp")));
    }

    /** Calendar formats stay poisoned: no served min/max, counts dropped. */
    public void testDeclaredYyyyMMddOverlayStillPoisonsStatsMap() throws Exception {
        Map<String, Object> meta = resolveDeclaredEpochStats(
            DataType.LONG,
            DatasetFieldMapping.withFormat("date", "start", "yyyyMMdd"),
            20251120L,
            20251120L,
            Map.of()
        );
        assertNull(meta.get(SourceStatisticsSerializer.columnMinKey("@timestamp")));
        assertNull(meta.get(SourceStatisticsSerializer.columnMaxKey("@timestamp")));
        assertEquals(Boolean.TRUE, meta.get(SourceStatisticsSerializer.columnMinUnservableKey("@timestamp")));
        assertEquals(Boolean.TRUE, meta.get(SourceStatisticsSerializer.columnMaxUnservableKey("@timestamp")));
        assertNull(meta.get(SourceStatisticsSerializer.columnValueCountKey("@timestamp")));
    }

    /**
     * Footer rescale is parquet/orc only. Text harvests, first_file_wins files without a native-type
     * snapshot, and non-integral inferred types stay poisoned. A string epoch sibling does not block
     * a LONG epoch column.
     */
    public void testRescaleableEpochScalesGates() {
        DeclaredReadSpec spec = DeclaredReadSpec.of(
            Map.of("@timestamp", "start"),
            Map.of("@timestamp", "epoch_second"),
            Set.of("@timestamp")
        );
        SourceStatisticsSerializer.EpochScale millis = new SourceStatisticsSerializer.EpochScale(DataType.DATETIME, 1_000L);
        Map<String, SourceStatisticsSerializer.EpochScale> scales = Map.of("@timestamp", millis);
        StoragePath a = StoragePath.of("s3://b/a.parquet");
        StoragePath b = StoragePath.of("s3://b/b.parquet");
        ExternalSchema schema = new ExternalSchema(List.of(attr("start", DataType.LONG)));
        SchemaReconciliation.FileSchemaInfo longInfo = new SchemaReconciliation.FileSchemaInfo(
            schema,
            null,
            null,
            Map.of("start", DataType.LONG)
        );
        SchemaReconciliation.FileSchemaInfo boolInfo = new SchemaReconciliation.FileSchemaInfo(
            schema,
            null,
            null,
            Map.of("start", DataType.BOOLEAN)
        );
        SchemaReconciliation.FileSchemaInfo unknown = new SchemaReconciliation.FileSchemaInfo(schema, null, null, null);
        assertEquals(
            Set.of("@timestamp"),
            ExternalSourceResolver.rescaleableEpochScales(true, false, Map.of(a, longInfo), spec, scales).keySet()
        );
        assertTrue(
            "csv harvest is already in the declared unit",
            ExternalSourceResolver.rescaleableEpochScales(false, false, Map.of(a, longInfo), spec, scales).isEmpty()
        );
        assertTrue(
            "first_file_wins sibling without a native-type snapshot",
            ExternalSourceResolver.rescaleableEpochScales(true, true, Map.of(a, longInfo, b, unknown), spec, scales).isEmpty()
        );
        assertTrue(
            "BOOLEAN sibling is not a linear epoch map",
            ExternalSourceResolver.rescaleableEpochScales(true, false, Map.of(a, longInfo, b, boolInfo), spec, scales).isEmpty()
        );

        DeclaredReadSpec mixedSpec = DeclaredReadSpec.of(
            Map.of("@timestamp", "start", "event", "day"),
            Map.of("@timestamp", "epoch_second", "event", "epoch_second"),
            Set.of("@timestamp", "event")
        );
        Map<String, SourceStatisticsSerializer.EpochScale> mixedScales = Map.of("@timestamp", millis, "event", millis);
        SchemaReconciliation.FileSchemaInfo mixedInfo = new SchemaReconciliation.FileSchemaInfo(
            schema,
            null,
            null,
            Map.of("start", DataType.LONG, "day", DataType.KEYWORD)
        );
        assertEquals(
            Set.of("@timestamp"),
            ExternalSourceResolver.rescaleableEpochScales(true, false, Map.of(a, mixedInfo), mixedSpec, mixedScales).keySet()
        );
    }

    /**
     * Out-of-range extrema stay poisoned even under {@code error_mode: null_field} — a valid superset of
     * the scan, but one rule is cheaper than two. The stats map must not serve a truncated min.
     */
    public void testDeclaredEpochOutOfRangeStaysPoisonedUnderNullField() throws Exception {
        Map<String, Object> meta = resolveDeclaredEpochStats(
            DataType.LONG,
            DatasetFieldMapping.withFormat("date", "start", "epoch_second"),
            Long.MAX_VALUE / 1_000L + 1,
            Long.MAX_VALUE / 1_000L + 1,
            Map.of("error_mode", "null_field")
        );
        assertNull(meta.get(SourceStatisticsSerializer.columnMinKey("@timestamp")));
        assertNull(meta.get(SourceStatisticsSerializer.columnMaxKey("@timestamp")));
        assertEquals(Boolean.TRUE, meta.get(SourceStatisticsSerializer.columnMinUnservableKey("@timestamp")));
        assertEquals(Boolean.TRUE, meta.get(SourceStatisticsSerializer.columnMaxUnservableKey("@timestamp")));
        assertNull(meta.get(SourceStatisticsSerializer.columnValueCountKey("@timestamp")));
    }

    private Map<String, Object> resolveDeclaredEpochStats(
        DataType physicalType,
        DatasetFieldMapping mapping,
        long min,
        long max,
        Map<String, Object> extraConfig
    ) throws Exception {
        String file = "s3://bucket/data/file1.parquet";
        Map<String, List<DatasetField>> schemasByPath = Map.of(file, List.of(attr("start", physicalType)));
        Map<String, List<StorageEntry>> listingsByPrefix = Map.of(
            StoragePath.of(DECLARED_GLOB).patternPrefix().toString(),
            List.of(entry(file, 100))
        );
        StubFormatReaderWithStats reader = new StubFormatReaderWithStats(schemasByPath, Map.of(file, 12L)) {
            @Override
            Optional<Map<String, SourceStatistics.ColumnStatistics>> columnsFor(String path) {
                return Optional.of(Map.of("start", new SourceStatistics.ColumnStatistics() {
                    @Override
                    public OptionalLong nullCount() {
                        return OptionalLong.of(0L);
                    }

                    @Override
                    public OptionalLong valueCount() {
                        return OptionalLong.of(12L);
                    }

                    @Override
                    public OptionalLong distinctCount() {
                        return OptionalLong.empty();
                    }

                    @Override
                    public Optional<Object> minValue() {
                        return Optional.of(min);
                    }

                    @Override
                    public Optional<Object> maxValue() {
                        return Optional.of(max);
                    }
                }));
            }
        };
        ExternalSourceResolver resolver = createResolverWithReader(new StubStorageProvider(listingsByPrefix, schemasByPath), reader, null);
        Map<String, DatasetFieldMapping> props = new LinkedHashMap<>();
        props.put("@timestamp", mapping);
        DatasetMapping declared = new DatasetMapping(new DatasetMapping.Mappings(DatasetMapping.Dynamic.TRUE, props));
        Map<String, Object> config = new HashMap<>(extraConfig);
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(DECLARED_GLOB), Map.of(DECLARED_GLOB, config), null, Map.of(DECLARED_GLOB, declared), null, future);
        return soleResolvedSource(future.actionGet(), DECLARED_GLOB).metadata().sourceMetadata();
    }

    /**
     * Under {@code dynamic: true} a declared column a complete (columnar) schema lacks is kept at its declared type
     * instead of rejecting the dataset, and resolution warns with the physical name, as the readers do, so a query
     * that never reads the column still carries the warning.
     */
    public void testNonStrictOverlayKeepsDeclaredColumnAbsentFromCompleteSchemaAndWarns() throws Exception {
        Map<String, DatasetFieldMapping> props = new LinkedHashMap<>();
        props.put("dept", new DatasetFieldMapping("keyword", "department"));
        ExternalSourceResolution resolution = resolveWithDeclaredMapping(
            List.of(attr("id", DataType.LONG)),
            props,
            DatasetMapping.Dynamic.TRUE
        );

        List<DatasetField> schema = soleResolvedSource(resolution, DECLARED_GLOB).metadata().schema();
        assertEquals(List.of("id", "dept"), schema.stream().map(DatasetField::name).toList());
        assertEquals(DataType.KEYWORD, schema.get(1).dataType());
        assertThat(resolution.warnings(), hasItem(SkipWarnings.absentColumnMessage("department")));
    }

    private static final String DECLARED_GLOB = "s3://bucket/data/*.parquet";

    /**
     * A stored mapping declaring {@code text} reads as {@code keyword}, and says so on the resolution rather than
     * swallowing it: the bytes match but matching does not, so a query whose meaning changes has to be told.
     * Warnings ride the resolution rather than {@code ThreadContext} for the reason
     * {@link #testShadowWarningReachesCallerAcrossAsyncCompletion} documents.
     */
    public void testStoredTextReadsAsKeywordAndWarns() throws Exception {
        Map<String, DatasetFieldMapping> props = new LinkedHashMap<>();
        props.put("msg", new DatasetFieldMapping("text", null));
        props.put("n", new DatasetFieldMapping("long", null));

        ExternalSourceResolution resolution = resolveWithDeclaredMapping(
            List.of(attr("msg", DataType.KEYWORD), attr("n", DataType.LONG)),
            props,
            DatasetMapping.Dynamic.FALSE
        );

        List<DatasetField> schema = soleResolvedSource(resolution, DECLARED_GLOB).metadata().schema();
        assertThat(schema.get(0).name(), equalTo("msg"));
        assertThat(schema.get(0).dataType(), equalTo(DataType.KEYWORD));

        List<String> warnings = resolution.warnings();
        assertEquals("summary + one detail", 2, warnings.size());
        assertEquals("Columns declared as [text] are read as [keyword]; declare them as [keyword]", warnings.get(0));
        assertEquals("column [msg] is declared [text] and is read as [keyword]", warnings.get(1));
    }

    /** No declared text column, no warning — the common case stays silent. */
    public void testNoWarningWhenNothingDeclaresText() throws Exception {
        Map<String, DatasetFieldMapping> props = new LinkedHashMap<>();
        props.put("msg", new DatasetFieldMapping("keyword", null));

        ExternalSourceResolution resolution = resolveWithDeclaredMapping(
            List.of(attr("msg", DataType.KEYWORD)),
            props,
            DatasetMapping.Dynamic.FALSE
        );

        assertThat(resolution.warnings(), empty());
    }

    /**
     * Coverage for the emitter's empty-map fast path, which is defensive rather than observable: deleting both it
     * and the no-substitutions return leaves this class green, because an empty map iterates zero times and
     * {@code SkipWarnings} writes nothing until something is added. The guards match
     * {@link ExternalSourceResolver#warnOnShadowedColumns}, so they stay; the outcome they produce is pinned by
     * {@link #testNoWarningWhenNothingDeclaresText}.
     */
    public void testNoWarningWhenDeclaredMappingsIsEmpty() throws Exception {
        String file = "s3://bucket/data/file1.parquet";
        ExternalSourceResolver resolver = createResolver(
            Map.of(file, List.of(attr("msg", DataType.KEYWORD))),
            Map.of(StoragePath.of(DECLARED_GLOB).patternPrefix().toString(), List.of(entry(file, 100)))
        );

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(DECLARED_GLOB), Map.of(DECLARED_GLOB, new HashMap<>()), null, Map.of(), null, future);

        assertThat(future.actionGet().warnings(), empty());
    }

    /**
     * A declared mapping is the entire schema for every file, so the per-file schema map holds one value
     * repeated once per key. It is built once and shared: composing an equal {@code FileSchemaInfo} per
     * file — through a throwaway single-entry map merged into the result — made the cost of answering a
     * schema discovery proportional to the file count, for a schema fully known before the listing ran.
     * <p>
     * The assertion is identity rather than equality on purpose. Equal-but-distinct records would satisfy
     * an {@code equals} check while still allocating one schema, one identity mapping and one record per
     * listed file, which is the whole of the defect.
     */
    public void testDeclaredSchemaMapSharesOneInstanceAcrossEveryFile() throws Exception {
        List<DatasetField> fileSchema = List.of(attr("event_ts", DataType.LONG), attr("msg", DataType.KEYWORD));
        Map<String, DatasetFieldMapping> properties = new LinkedHashMap<>();
        properties.put("event_ts", new DatasetFieldMapping("long", null));
        properties.put("msg", new DatasetFieldMapping("keyword", null));

        int fileCount = 8;
        List<StorageEntry> files = new ArrayList<>(fileCount);
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        for (int i = 0; i < fileCount; i++) {
            String file = "s3://bucket/data/file" + i + ".parquet";
            files.add(entry(file, 100));
            schemasByPath.put(file, fileSchema);
        }
        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
        listingsByPrefix.put(StoragePath.of(DECLARED_GLOB).patternPrefix().toString(), files);

        ExternalSourceResolver resolver = createResolver(schemasByPath, listingsByPrefix);
        DatasetMapping mapping = new DatasetMapping(new DatasetMapping.Mappings(DatasetMapping.Dynamic.FALSE, properties));
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(
            resolver,
            List.of(DECLARED_GLOB),
            Map.of(DECLARED_GLOB, new HashMap<>()),
            null,
            Map.of(DECLARED_GLOB, mapping),
            null,
            future
        );
        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(future.actionGet(), DECLARED_GLOB);

        assertNotNull(resolved);
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = resolved.schemaMap();
        assertThat("every listed file is keyed", schemaMap.size(), equalTo(fileCount));
        SchemaReconciliation.FileSchemaInfo shared = schemaMap.values().iterator().next();
        for (Map.Entry<StoragePath, SchemaReconciliation.FileSchemaInfo> e : schemaMap.entrySet()) {
            assertSame("one declared schema backs every key, not one record per file", shared, e.getValue());
        }
    }

    /**
     * A declared mapping is the whole schema, so reporting it needs no file. The one file the declared rail opens
     * is the coercibility check, which exists because a columnar reader emits nulls rather than failing on a
     * declared type it cannot coerce — a read-time failure. A query that discards every row never performs that
     * cast, so the read is skipped and the rail costs no files at all.
     * <p>
     * Counted rather than inferred: the resolve succeeded before this change too, having quietly paid for a file.
     */
    public void testDeclaredSchemaDiscoveryReadsNoFooter() throws Exception {
        Map<String, DatasetFieldMapping> properties = new LinkedHashMap<>();
        properties.put("event_ts", new DatasetFieldMapping("long", null));
        List<DatasetField> fileSchema = List.of(attr("event_ts", DataType.LONG));

        List<StorageEntry> files = new ArrayList<>();
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        Map<String, Long> rowCounts = new HashMap<>();
        for (int i = 0; i < 4; i++) {
            String file = "s3://bucket/data/file" + i + ".parquet";
            files.add(entry(file, 100));
            schemas.put(file, fileSchema);
            rowCounts.put(file, 1L);
        }
        Map<String, List<StorageEntry>> listings = Map.of(StoragePath.of(DECLARED_GLOB).patternPrefix().toString(), files);
        ThreeFileStats stats = new ThreeFileStats(schemas, rowCounts);
        DatasetMapping mapping = new DatasetMapping(new DatasetMapping.Mappings(DatasetMapping.Dynamic.FALSE, properties));

        // Two counters, because they catch different things: the format-reader counter sees a footer parse, the
        // provider counter sees any object opened at all, a length or mtime probe included. "The file is not
        // touched" is the second one being zero, and only the listing itself remaining.
        AtomicInteger discoveryReads = new AtomicInteger();
        CountingStorageProvider discoveryProvider = new CountingStorageProvider(listings, schemas);
        ExternalSourceResolver discovery = buildStatsResolver(discoveryProvider, stats, discoveryReads, null);
        assertNotNull(soleResolvedSource(resolveDeclared(discovery, mapping, Set.of(DECLARED_GLOB)), DECLARED_GLOB));
        assertEquals("no footer is parsed when no rows are read", 0, discoveryReads.get());
        assertEquals("and no object is opened at all", 0, discoveryProvider.schemaCallCount.get());
        assertEquals("the listing itself still happens, once", 1, discoveryProvider.listCallCount.get());

        // The control, and the half that must not regress: a query that reads rows still opens the anchor, because
        // that is where the silent-null cast this guards would happen.
        AtomicInteger readingReads = new AtomicInteger();
        ExternalSourceResolver reading = buildStatsResolver(new StubStorageProvider(listings, schemas), stats, readingReads, null);
        assertNotNull(soleResolvedSource(resolveDeclared(reading, mapping, Set.of()), DECLARED_GLOB));
        assertThat("a query that reads rows still validates the declaration", readingReads.get(), greaterThan(0));
    }

    private ExternalSourceResolution resolveDeclared(ExternalSourceResolver resolver, DatasetMapping mapping, Set<String> noRowPaths) {
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(
            resolver,
            List.of(DECLARED_GLOB),
            Map.of(DECLARED_GLOB, new HashMap<>()),
            null,
            Map.of(DECLARED_GLOB, mapping),
            Set.of(),
            noRowPaths,
            future
        );
        return future.actionGet();
    }

    /**
     * A bounded listing's file count is the files seen within the bound, not the dataset's total, so it must be
     * marked partial. The declared rail is the one a declared mapping takes and the case a bound most often
     * applies to, and it builds its metadata separately from the inferred rail — so the marking has to exist on
     * both, and nothing else asserts it here.
     */
    public void testDeclaredRailMarksStatsPartialWhenTheListingWasBounded() throws Exception {
        Map<String, DatasetFieldMapping> properties = new LinkedHashMap<>();
        properties.put("event_ts", new DatasetFieldMapping("long", null));
        List<DatasetField> fileSchema = List.of(attr("event_ts", DataType.LONG));

        int fileCount = 1500;
        List<StorageEntry> files = new ArrayList<>(fileCount);
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        for (int i = 0; i < fileCount; i++) {
            String file = String.format(Locale.ROOT, "s3://bucket/data/file%05d.parquet", i);
            files.add(entry(file, 100));
            schemasByPath.put(file, fileSchema);
        }
        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
        listingsByPrefix.put(StoragePath.of(DECLARED_GLOB).patternPrefix().toString(), files);

        ExternalSourceResolver resolver = createResolver(schemasByPath, listingsByPrefix);
        DatasetMapping mapping = new DatasetMapping(new DatasetMapping.Mappings(DatasetMapping.Dynamic.FALSE, properties));
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(
            resolver,
            List.of(DECLARED_GLOB),
            Map.of(DECLARED_GLOB, new HashMap<>()),
            null,
            Map.of(DECLARED_GLOB, mapping),
            Set.of(),
            Set.of(DECLARED_GLOB),
            future
        );
        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(future.actionGet(), DECLARED_GLOB);

        assertNotNull(resolved);
        assertTrue("the listing must have been bounded for this to be the case under test", resolved.fileList().isTruncated());
        assertEquals(
            "a floor must not be presented as the dataset's file count",
            Boolean.TRUE,
            resolved.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL)
        );
    }

    /**
     * A declared-mapping (non-comma, {@code dynamic: false}) dataset resolved twice through the same cache
     * service lists only once: the second resolve gets the same {@link FileList} object by identity.
     * <p>
     * Pins that the declared rail's listing-cache key is distinctive enough that a warm second resolve does
     * not list again, and that the entries are shared by object identity rather than copied — a copy-per-query
     * holds the listing in memory once per concurrent query, which multiplied a 1 GiB search node into OOM.
     * <p>
     * Two details make this the bounded rail rather than the unbounded one, which shared already:
     * {@code pathsRequiringStats} is {@code Set.of()} and not {@code null}, since {@link ResolutionDemand#of}
     * reads null as every path wanting stats and the extent is then UNBOUNDED; and the file count is over
     * {@link PartitionConfig#DEFAULT_PARTITION_SAMPLE_SIZE}, so the bound bites. The truncation assert proves both.
     */
    public void testDeclaredMappingListingIsSharedBetweenResolves() throws Exception {
        Map<String, DatasetFieldMapping> properties = new LinkedHashMap<>();
        properties.put("event_ts", new DatasetFieldMapping("long", null));
        List<DatasetField> fileSchema = List.of(attr("event_ts", DataType.LONG));

        // Over the sample size, or the listing comes back whole and the bounded rail never runs.
        int fileCount = PartitionConfig.DEFAULT_PARTITION_SAMPLE_SIZE + 500;
        List<StorageEntry> files = new ArrayList<>(fileCount);
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        for (int i = 0; i < fileCount; i++) {
            String file = String.format(Locale.ROOT, "s3://bucket/data/file%05d.parquet", i);
            files.add(entry(file, 100));
            schemasByPath.put(file, fileSchema);
        }
        Map<String, List<StorageEntry>> listingsByPrefix = Map.of(StoragePath.of(DECLARED_GLOB).patternPrefix().toString(), files);
        DatasetMapping mapping = new DatasetMapping(new DatasetMapping.Mappings(DatasetMapping.Dynamic.FALSE, properties));

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            CountingStorageProvider provider = new CountingStorageProvider(listingsByPrefix, schemasByPath);
            ExternalSourceResolver resolver = createResolverWithCache(provider, schemasByPath, cacheService);

            PlainActionFuture<ExternalSourceResolution> future1 = new PlainActionFuture<>();
            resolvePaths(
                resolver,
                List.of(DECLARED_GLOB),
                Map.of(DECLARED_GLOB, new HashMap<>()),
                null,
                Map.of(DECLARED_GLOB, mapping),
                Set.of(),
                future1
            );
            ExternalSourceResolution.ResolvedSource first = soleResolvedSource(future1.actionGet(), DECLARED_GLOB);
            assertNotNull(first);
            // Without this the test passes on the unbounded rail, which shared before this change.
            assertTrue("resolution must have listed a bounded prefix, or this pins the wrong rail", first.fileList().isTruncated());
            int listsAfterFirst = provider.listCallCount.get();

            PlainActionFuture<ExternalSourceResolution> future2 = new PlainActionFuture<>();
            resolvePaths(
                resolver,
                List.of(DECLARED_GLOB),
                Map.of(DECLARED_GLOB, new HashMap<>()),
                null,
                Map.of(DECLARED_GLOB, mapping),
                Set.of(),
                future2
            );
            ExternalSourceResolution.ResolvedSource second = soleResolvedSource(future2.actionGet(), DECLARED_GLOB);
            assertNotNull(second);

            assertEquals("second resolve does not list again", listsAfterFirst, provider.listCallCount.get());
            assertSame("and holds the same listing, not a copy", first.fileList(), second.fileList());
        }
    }

    /** Resolves a one-file parquet glob under a declared mapping — the harness for the columnar declaration rejects. */
    private ExternalSourceResolution resolveWithDeclaredMapping(
        List<DatasetField> fileSchema,
        Map<String, DatasetFieldMapping> properties,
        DatasetMapping.Dynamic dynamic
    ) throws Exception {
        String file = "s3://bucket/data/file1.parquet";
        Map<String, List<DatasetField>> schemasByPath = Map.of(file, fileSchema);
        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
        listingsByPrefix.put(StoragePath.of(DECLARED_GLOB).patternPrefix().toString(), List.of(entry(file, 100)));

        ExternalSourceResolver resolver = createResolver(schemasByPath, listingsByPrefix);
        DatasetMapping mapping = new DatasetMapping(new DatasetMapping.Mappings(dynamic, properties));
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(
            resolver,
            List.of(DECLARED_GLOB),
            Map.of(DECLARED_GLOB, new HashMap<>()),
            null,
            Map.of(DECLARED_GLOB, mapping),
            null,
            future
        );
        return future.actionGet();
    }

    // ===== schema_max_fields on the resolver's declared and union rails =====

    /**
     * A declaration wider than the dataset's {@code schema_max_fields} is refused on both glob rails: strict
     * ({@code dynamic: false}) and the non-strict overlay ({@code dynamic: true}). Each rail runs its own
     * {@code checkDeclaredWidth}, so dropping either one fails its half. At the cap both rails resolve.
     */
    public void testDeclaredWidthOverCapIsRefusedOnGlobStrictAndOverlay() throws Exception {
        Map<String, DatasetFieldMapping> props = new LinkedHashMap<>();
        props.put("a", new DatasetFieldMapping("long", null));
        props.put("b", new DatasetFieldMapping("long", null));
        List<DatasetField> fileSchema = List.of(attr("a", DataType.LONG), attr("b", DataType.LONG));
        for (DatasetMapping.Dynamic dynamic : List.of(DatasetMapping.Dynamic.FALSE, DatasetMapping.Dynamic.TRUE)) {
            Exception e = expectThrows(
                Exception.class,
                () -> resolveDeclaredWithConfig(fileSchema, props, dynamic, Map.of("schema_max_fields", 1), null)
            );
            assertThat("dynamic=" + dynamic, e.getMessage(), containsString("declares [2] columns, more than the [1] allowed"));
            assertEquals("dynamic=" + dynamic, RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
            assertNotNull(
                "dynamic=" + dynamic,
                soleResolvedSource(
                    resolveDeclaredWithConfig(fileSchema, props, dynamic, Map.of("schema_max_fields", 2), null),
                    DECLARED_GLOB
                )
            );
        }
    }

    /**
     * The strict rail's coercibility probe reads the anchor's footer with the cap raised to its ceiling: a declared
     * dataset is not capped by how many columns its files have. The inferred rail keeps the dataset's cap. The stub
     * reader enforces {@code schema_max_fields} from its config, as Parquet does.
     */
    public void testStrictDeclaredProbeLiftsTheReaderCap() throws Exception {
        Map<String, DatasetFieldMapping> props = new LinkedHashMap<>();
        props.put("a", new DatasetFieldMapping("long", null));
        List<DatasetField> fileSchema = List.of(attr("a", DataType.LONG), attr("b", DataType.LONG), attr("c", DataType.LONG));
        List<Object> capsSeen = new CopyOnWriteArrayList<>();
        Map<String, Object> config = Map.of("schema_max_fields", 2);

        ExternalSourceResolution strict = resolveDeclaredWithConfig(fileSchema, props, DatasetMapping.Dynamic.FALSE, config, capsSeen);
        assertNotNull(soleResolvedSource(strict, DECLARED_GLOB));
        assertThat("the probe read the footer at the ceiling", capsSeen, hasItem(ExternalSourceSettings.MAX_SCHEMA_MAX_FIELDS));

        List<Object> inferredCaps = new CopyOnWriteArrayList<>();
        Exception e = expectThrows(
            Exception.class,
            () -> resolveDeclaredWithConfig(fileSchema, props, DatasetMapping.Dynamic.TRUE, config, inferredCaps)
        );
        assertThat(e.getMessage(), containsString("more than [2] columns"));
    }

    /** The merged schema under {@code union_by_name} is held to the dataset's cap, though each file is under it. */
    public void testUnionByNameMergedWidthOverDatasetCapIsRefused() throws Exception {
        Map<String, List<DatasetField>> schemasByPath = Map.of(
            "s3://bucket/data/file1.parquet",
            List.of(attr("a", DataType.LONG), attr("b", DataType.LONG)),
            "s3://bucket/data/file2.parquet",
            List.of(attr("c", DataType.LONG), attr("d", DataType.LONG))
        );
        List<StorageEntry> listing = List.of(entry("s3://bucket/data/file1.parquet", 100), entry("s3://bucket/data/file2.parquet", 100));
        Map<String, Object> capped = new HashMap<>(configFor(FormatReader.SchemaResolution.UNION_BY_NAME));
        capped.put("schema_max_fields", 3);
        Exception e = expectThrows(Exception.class, () -> resolveMultiFileWithConfig(DECLARED_GLOB, schemasByPath, listing, capped));
        assertThat(e.getMessage(), containsString("the union of the files' columns has more than [3] fields"));
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));

        capped.put("schema_max_fields", 4);
        ExternalSourceResolution atCap = resolveMultiFileWithConfig(DECLARED_GLOB, schemasByPath, listing, capped);
        assertEquals(4, soleResolvedSource(atCap, DECLARED_GLOB).metadata().schema().size());
    }

    /**
     * Resolves a one-file parquet glob under a declared mapping with the given dataset config. When {@code capsSeen} is
     * non-null the reader enforces {@code schema_max_fields} from its config (default 1000) and records each cap it
     * was configured with.
     */
    private ExternalSourceResolution resolveDeclaredWithConfig(
        List<DatasetField> fileSchema,
        Map<String, DatasetFieldMapping> properties,
        DatasetMapping.Dynamic dynamic,
        Map<String, Object> config,
        @Nullable List<Object> capsSeen
    ) throws Exception {
        String file = "s3://bucket/data/file1.parquet";
        Map<String, List<DatasetField>> schemasByPath = Map.of(file, fileSchema);
        Map<String, List<StorageEntry>> listingsByPrefix = Map.of(
            StoragePath.of(DECLARED_GLOB).patternPrefix().toString(),
            List.of(entry(file, 100))
        );
        ExternalSourceResolver resolver = capsSeen == null
            ? createResolver(schemasByPath, listingsByPrefix)
            : createResolverWithReader(
                new StubStorageProvider(listingsByPrefix, schemasByPath),
                new CapEnforcingStubReader(schemasByPath, ExternalSourceSettings.DEFAULT_SCHEMA_MAX_FIELDS, capsSeen),
                null
            );
        DatasetMapping mapping = new DatasetMapping(new DatasetMapping.Mappings(dynamic, properties));
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(
            resolver,
            List.of(DECLARED_GLOB),
            Map.of(DECLARED_GLOB, new HashMap<>(config)),
            null,
            Map.of(DECLARED_GLOB, mapping),
            null,
            future
        );
        return future.actionGet();
    }

    /** A stub reader that refuses a file wider than its configured {@code schema_max_fields}, the way Parquet does. */
    private static class CapEnforcingStubReader extends StubFormatReader {
        private final Map<String, List<DatasetField>> schemas;
        private final int cap;
        private final List<Object> capsSeen;

        CapEnforcingStubReader(Map<String, List<DatasetField>> schemas, int cap, List<Object> capsSeen) {
            super(schemas);
            this.schemas = schemas;
            this.cap = cap;
            this.capsSeen = capsSeen;
        }

        @Override
        public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
            Object configured = config == null ? null : config.get("schema_max_fields");
            if (configured == null) {
                return Configured.empty(this);
            }
            capsSeen.add(configured);
            int newCap = ((Number) configured).intValue();
            return Configured.fromKnownSubset(new CapEnforcingStubReader(schemas, newCap, capsSeen), config, Set.of("schema_max_fields"));
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            SourceMetadata metadata = super.metadata(object);
            if (metadata.schema().size() > cap) {
                throw ExternalClientException.schemaTooWide("file has more than [" + cap + "] columns");
            }
            return metadata;
        }
    }

    /**
     * Configure-time notices belong to the dataset's options, not to a file, and the strict declared-schema rail reads
     * no file at all; they are raised once per path in {@code resolveNextPath} so every rail delivers them, and the
     * inferred rail, which reads metadata per file, delivers them exactly once too.
     */
    public void testConfigWarningsDeliveredOncePerPathOnEveryRail() throws Exception {
        String file = "s3://bucket/data/file1.parquet";
        Map<String, List<DatasetField>> schemasByPath = Map.of(file, List.of(attr("id", DataType.INTEGER)));
        CountingStorageProvider provider = new CountingStorageProvider(
            Map.of("s3://bucket/data/", List.of(entry(file, 100))),
            schemasByPath
        );
        String notice = "option [x] is undone by option [y]";
        FormatReader reader = new StubFormatReader(schemasByPath) {
            @Override
            public List<String> configWarnings() {
                return List.of(notice);
            }
        };
        ExternalSourceResolver resolver = createResolverWithReader(provider, reader, null);

        Map<String, DatasetFieldMapping> props = new LinkedHashMap<>();
        props.put("id", new DatasetFieldMapping("integer", null));
        DatasetMapping strict = new DatasetMapping(new DatasetMapping.Mappings(DatasetMapping.Dynamic.FALSE, props));
        PlainActionFuture<ExternalSourceResolution> strictFuture = new PlainActionFuture<>();
        resolvePaths(
            resolver,
            List.of(DECLARED_GLOB),
            Map.of(DECLARED_GLOB, new HashMap<>()),
            null,
            Map.of(DECLARED_GLOB, strict),
            null,
            strictFuture
        );
        assertEquals("strict reads no file, the notice must still arrive", List.of(notice), strictFuture.actionGet().warnings());

        PlainActionFuture<ExternalSourceResolution> inferredFuture = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(DECLARED_GLOB), Map.of(DECLARED_GLOB, new HashMap<>()), inferredFuture);
        assertEquals(
            "inferred reads metadata per file, the notice must arrive once",
            List.of(notice),
            inferredFuture.actionGet().warnings()
        );
    }

    /**
     * A brace group holds a comma the glob grammar owns, so the anchor for the once-per-path config notice must come
     * from the shared comma decomposition; splitting on the first comma would leave no extension to resolve the format
     * from and the notice would be dropped for a query that otherwise works.
     */
    public void testConfigWarningsDeliveredForBraceGroupGlob() throws Exception {
        String glob = "s3://bucket/data/{a,b}/*.parquet";
        String file = "s3://bucket/data/a/file1.parquet";
        Map<String, List<DatasetField>> schemasByPath = Map.of(file, List.of(attr("id", DataType.INTEGER)));
        CountingStorageProvider provider = new CountingStorageProvider(
            Map.of("s3://bucket/data/", List.of(entry(file, 100))),
            schemasByPath
        );
        String notice = "option [x] is undone by option [y]";
        FormatReader reader = new StubFormatReader(schemasByPath) {
            @Override
            public List<String> configWarnings() {
                return List.of(notice);
            }
        };
        ExternalSourceResolver resolver = createResolverWithReader(provider, reader, null);

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>()), future);
        ExternalSourceResolution resolution = future.actionGet();

        assertEquals(1, soleResolvedSource(resolution, glob).fileList().fileCount());
        assertEquals(List.of(notice), resolution.warnings());
    }

    // ===== FIRST_FILE_WINS tests (current behavior) =====

    private static final String FOLDER = "s3://bucket/data/";

    private static Map<String, List<DatasetField>> parquetSchemas(String... paths) {
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        for (String path : paths) {
            schemas.put(path, List.of(attr("emp_no", DataType.INTEGER)));
        }
        return schemas;
    }

    /**
     * A folder under a declared format lists recursively and keeps only the names that format implies, whatever their
     * case, and the resolver stamps the suffixes it derived. The derivation is pinned here, not just its effect: the
     * reader's extension bare and followed by each registered compression extension, lower-cased, in a stable order.
     */
    public void testFolderUnderADeclaredFormatKeepsOnlyThatFormatAndStampsTheSuffixes() throws Exception {
        Map<String, List<DatasetField>> schemas = parquetSchemas("s3://bucket/data/file1.parquet", "s3://bucket/data/sub/file2.PARQUET");
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/file1.parquet", 100),
            entry("s3://bucket/data/file1.parquet.sha256", 64),
            entry("s3://bucket/data/_SUCCESS", 0),
            entry("s3://bucket/data/sub/file2.PARQUET", 200)
        );

        ExternalSourceResolution resolution = resolveResourceWithConfig(
            FOLDER,
            schemas,
            Map.of(FOLDER, listing),
            Map.of("format", "parquet")
        );

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, FOLDER);
        assertEquals(
            List.of("s3://bucket/data/file1.parquet", "s3://bucket/data/sub/file2.PARQUET"),
            IntStream.range(0, resolved.fileList().fileCount()).mapToObj(i -> resolved.fileList().path(i).toString()).toList()
        );
        assertEquals(
            "the reader's extension, bare and with the gzip codec's, lower-cased and sorted",
            List.of(".parquet", ".parquet.gz"),
            resolved.metadata().config().get(ExclusionConfig.FOLDER_FORMAT_SUFFIXES_KEY)
        );
    }

    /**
     * A trailing slash is a folder only under a declared file format. With none, or with one no reader is registered
     * for, the path stays an object reference, so the folder is never listed. Both cases fail either way (nothing
     * implies a format), which is why the assertion is on the listing and not on the failure: the control lists, and
     * these must not.
     */
    public void testATrailingSlashWithoutAFileFormatIsNeverListed() throws Exception {
        Map<String, List<DatasetField>> schemas = parquetSchemas("s3://bucket/data/file1.parquet");
        List<StorageEntry> listing = List.of(entry("s3://bucket/data/file1.parquet", 100));
        AtomicInteger listings = new AtomicInteger();
        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>() {
            @Override
            public List<StorageEntry> getOrDefault(Object key, List<StorageEntry> defaultValue) {
                listings.incrementAndGet();
                return super.getOrDefault(key, defaultValue);
            }
        };
        listingsByPrefix.put(FOLDER, listing);

        assertEquals(
            "control: under a declared format the folder resolves",
            1,
            soleResolvedSource(resolveResourceWithConfig(FOLDER, schemas, listingsByPrefix, Map.of("format", "parquet")), FOLDER).fileList()
                .fileCount()
        );
        assertThat("and is listed", listings.get(), greaterThan(0));

        listings.set(0);
        expectThrows(Exception.class, () -> resolveResourceWithConfig(FOLDER, schemas, listingsByPrefix, Map.of()));
        expectThrows(Exception.class, () -> resolveResourceWithConfig(FOLDER, schemas, listingsByPrefix, Map.of("format", "iceberg")));
        assertEquals("with no file format the folder is never listed", 0, listings.get());
    }

    /**
     * The suffixes a folder keeps follow what the reader can open: every extension bare, and with a compression extension
     * only for a reader that reads a whole-file compressed object. A footer-based format cannot, so its compressed
     * variant is skipped instead of failing the query.
     */
    public void testFolderFormatSuffixesFollowWholeFileCompressionSupport() {
        Set<String> codecs = Set.of(".gz", ".zst");
        FormatReader sequential = mock(FormatReader.class);
        when(sequential.fileExtensions()).thenReturn(List.of(".NDJSON", "jsonl"));
        when(sequential.supportsWholeFileCompression()).thenReturn(true);
        FormatReader footerBased = mock(FormatReader.class);
        when(footerBased.fileExtensions()).thenReturn(List.of(".parquet"));
        when(footerBased.supportsWholeFileCompression()).thenReturn(false);

        assertEquals(
            "extensions lower-cased and dot-prefixed, each bare and with every codec, sorted",
            List.of(".jsonl", ".jsonl.gz", ".jsonl.zst", ".ndjson", ".ndjson.gz", ".ndjson.zst"),
            ExternalSourceResolver.folderFormatSuffixes(sequential, codecs)
        );
        assertEquals(List.of(".parquet"), ExternalSourceResolver.folderFormatSuffixes(footerBased, codecs));
        assertEquals(List.of(".jsonl", ".ndjson"), ExternalSourceResolver.folderFormatSuffixes(sequential, Set.of()));
    }

    /** The resolver refuses what registration refuses, for a source that skipped registration. */
    public void testAListMixingAFolderWithAnObjectIsRefusedUnderADeclaredFormat() throws Exception {
        String mixed = FOLDER + ",s3://bucket/other/file3.parquet";
        Map<String, List<DatasetField>> schemas = parquetSchemas("s3://bucket/data/file1.parquet", "s3://bucket/other/file3.parquet");
        Map<String, List<StorageEntry>> listings = Map.of(FOLDER, List.of(entry("s3://bucket/data/file1.parquet", 100)));

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> resolveResourceWithConfig(mixed, schemas, listings, Map.of("format", "parquet"))
        );
        assertThat(e.getMessage(), containsString("cannot mix a folder"));
    }

    /**
     * Multi-file glob with three files whose schemas widen across files: the anchor (file1) has
     * a strict subset of file2's columns, and file3 has a strict subset of file1's columns.
     * The two strategies must produce different but equally well-defined schemas:
     * <ul>
     *   <li>FFW pins the anchor's columns ([emp_no, name]); columns present only in non-anchor
     *       files (extra) are dropped, columns missing from non-anchor files are filled at read
     *       time.</li>
     *   <li>UNION_BY_NAME unions all columns in first-seen order ([emp_no, name, extra]); types
     *       are preserved verbatim since each column's type is consistent across files.</li>
     * </ul>
     */
    public void testMultiFileResolvedSchemaPerStrategy() throws Exception {
        List<DatasetField> schema1 = List.of(attr("emp_no", DataType.INTEGER), attr("name", DataType.KEYWORD));
        List<DatasetField> schema2 = List.of(
            attr("emp_no", DataType.INTEGER),
            attr("name", DataType.KEYWORD),
            attr("extra", DataType.LONG)
        );
        List<DatasetField> schema3 = List.of(attr("emp_no", DataType.INTEGER));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/file1.parquet", schema1);
        schemasByPath.put("s3://bucket/data/file2.parquet", schema2);
        schemasByPath.put("s3://bucket/data/file3.parquet", schema3);

        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/file1.parquet", 100),
            entry("s3://bucket/data/file2.parquet", 200),
            entry("s3://bucket/data/file3.parquet", 300)
        );

        Map<FormatReader.SchemaResolution, List<String>> expectedDataColumnNames = Map.of(
            FormatReader.SchemaResolution.FIRST_FILE_WINS,
            List.of("emp_no", "name"),
            FormatReader.SchemaResolution.UNION_BY_NAME,
            List.of("emp_no", "name", "extra")
        );

        for (FormatReader.SchemaResolution strategy : MULTI_FILE_STRATEGIES) {
            ExternalSourceResolution resolution = resolveMultiFileWithConfig(
                "s3://bucket/data/*.parquet",
                schemasByPath,
                listing,
                configFor(strategy)
            );

            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/*.parquet");
            assertNotNull("[" + strategy + "] resolved source must not be null", resolved);
            List<String> expectedDataNames = expectedDataColumnNames.get(strategy);
            List<DatasetField> resolvedSchema = resolved.metadata().schema();
            assertEquals("[" + strategy + "] resolved schema width", expectedDataNames.size(), resolvedSchema.size());
            List<String> dataNames = resolvedSchema.stream().limit(expectedDataNames.size()).map(DatasetField::name).toList();
            assertEquals("[" + strategy + "] resolved data column names", expectedDataNames, dataNames);
        }

        ExternalSourceResolution omitted = resolveMultiFileWithConfig("s3://bucket/data/*.parquet", schemasByPath, listing, Map.of());
        ExternalSourceResolution.ResolvedSource omittedResolved = soleResolvedSource(omitted, "s3://bucket/data/*.parquet");
        List<String> omittedNames = omittedResolved.metadata().schema().stream().map(DatasetField::name).toList();
        assertEquals("omitted schema_resolution must match first_file_wins width", 2, omittedNames.size());
        assertEquals("omitted schema_resolution must match first_file_wins columns", List.of("emp_no", "name"), omittedNames);
        assertFalse("omitted config must drop later-file extra columns", omittedNames.contains("extra"));
    }

    /**
     * Same shape as {@link #testMultiFileResolvedSchemaPerStrategy} but with no column types
     * that could widen — under UBN, every union column keeps its original type. Locks in that
     * FFW drops extra non-anchor columns ({@code c:LONG}) while UBN preserves them in
     * first-seen order.
     */
    public void testMultiFileMismatchedSchemasPerStrategy() throws Exception {
        List<DatasetField> schema1 = List.of(attr("a", DataType.KEYWORD), attr("b", DataType.INTEGER));
        List<DatasetField> schema2 = List.of(attr("a", DataType.KEYWORD), attr("b", DataType.INTEGER), attr("c", DataType.LONG));
        List<DatasetField> schema3 = List.of(attr("a", DataType.KEYWORD));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/f1.parquet", schema1);
        schemasByPath.put("s3://bucket/data/f2.parquet", schema2);
        schemasByPath.put("s3://bucket/data/f3.parquet", schema3);

        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/f1.parquet", 10),
            entry("s3://bucket/data/f2.parquet", 20),
            entry("s3://bucket/data/f3.parquet", 30)
        );

        Map<FormatReader.SchemaResolution, List<String>> expectedDataColumnNames = Map.of(
            FormatReader.SchemaResolution.FIRST_FILE_WINS,
            List.of("a", "b"),
            FormatReader.SchemaResolution.UNION_BY_NAME,
            List.of("a", "b", "c")
        );

        for (FormatReader.SchemaResolution strategy : MULTI_FILE_STRATEGIES) {
            ExternalSourceResolution resolution = resolveMultiFileWithConfig(
                "s3://bucket/data/*.parquet",
                schemasByPath,
                listing,
                configFor(strategy)
            );

            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/*.parquet");
            assertNotNull("[" + strategy + "] resolved source must not be null", resolved);
            List<String> expectedDataNames = expectedDataColumnNames.get(strategy);
            List<DatasetField> resolvedSchema = resolved.metadata().schema();
            assertEquals("[" + strategy + "] resolved schema width", expectedDataNames.size(), resolvedSchema.size());
            List<String> dataNames = resolvedSchema.stream().limit(expectedDataNames.size()).map(DatasetField::name).toList();
            assertEquals("[" + strategy + "] resolved data column names", expectedDataNames, dataNames);
        }
    }

    /**
     * Single-file glob expands to one entry. Both strategies must produce an identical
     * user-observable schema: the file's columns, in declaration order, with the same types.
     * The FFW path skips the multi-file stats-aggregation branch entirely; the UBN path runs
     * the reconciliation loop on a single-entry map and ends up unifying the schema with itself.
     */
    public void testSingleFileGlobSchemaInvariantAcrossStrategies() throws Exception {
        List<DatasetField> schema = List.of(attr("id", DataType.LONG), attr("value", DataType.DOUBLE));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/only.parquet", schema);

        for (FormatReader.SchemaResolution strategy : MULTI_FILE_STRATEGIES) {
            ExternalSourceResolution resolution = resolveMultiFileWithConfig(
                "s3://bucket/data/*.parquet",
                schemasByPath,
                List.of(entry("s3://bucket/data/only.parquet", 500)),
                configFor(strategy)
            );

            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/*.parquet");
            assertNotNull("[" + strategy + "] resolved source must not be null", resolved);
            List<DatasetField> resolvedSchema = resolved.metadata().schema();
            assertEquals("[" + strategy + "] resolved schema width", 2, resolvedSchema.size());
            assertEquals("[" + strategy + "] resolved column 0 name", "id", resolvedSchema.get(0).name());
            assertEquals("[" + strategy + "] resolved column 1 name", "value", resolvedSchema.get(1).name());
            assertEquals("[" + strategy + "] resolved column 0 type", DataType.LONG, resolvedSchema.get(0).dataType());
            assertEquals("[" + strategy + "] resolved column 1 type", DataType.DOUBLE, resolvedSchema.get(1).dataType());
        }
    }

    public void testFfwFooterAggregateRewritesUnrepresentableDatetimeColumn() {
        Map<String, Object> f1 = new HashMap<>();
        f1.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        f1.put(SourceStatisticsSerializer.columnMinKey("ts"), 1000L);
        f1.put(SourceStatisticsSerializer.columnMaxKey("ts"), 5000L);
        f1.put(SourceStatisticsSerializer.columnValueCountKey("ts"), 2L);
        f1.put(SourceStatisticsSerializer.columnNullCountKey("ts"), 0L);
        f1.put(SourceStatisticsSerializer.columnMinKey("id"), 1L);
        f1.put(SourceStatisticsSerializer.columnMaxKey("id"), 9L);
        f1.put(SourceStatisticsSerializer.columnValueCountKey("id"), 2L);
        f1.put(SourceStatisticsSerializer.columnNullCountKey("id"), 0L);
        Map<String, Object> f2 = new HashMap<>();
        f2.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        f2.put(SourceStatisticsSerializer.columnMinKey("ts"), 2_000_000L);
        f2.put(SourceStatisticsSerializer.columnMaxKey("ts"), 9_000_000L);
        f2.put(SourceStatisticsSerializer.columnValueCountKey("ts"), 2L);
        f2.put(SourceStatisticsSerializer.columnNullCountKey("ts"), 0L);
        f2.put(SourceStatisticsSerializer.columnMinKey("id"), 3L);
        f2.put(SourceStatisticsSerializer.columnMaxKey("id"), 7L);
        f2.put(SourceStatisticsSerializer.columnValueCountKey("id"), 2L);
        f2.put(SourceStatisticsSerializer.columnNullCountKey("id"), 0L);
        SourceMetadata m1 = new SimpleSourceMetadata(
            List.of(attr("ts", DataType.DATETIME), attr("id", DataType.LONG)),
            "parquet",
            "file:///1.parquet",
            null,
            null,
            f1,
            null
        );
        SourceMetadata m2 = new SimpleSourceMetadata(
            List.of(attr("ts", DataType.DATE_NANOS), attr("id", DataType.LONG)),
            "parquet",
            "file:///2.parquet",
            null,
            null,
            f2,
            null
        );

        Map<String, Object> agg = ExternalSourceResolver.aggregateFileStatistics(List.of(m1, m2), true);
        assertNotNull(agg);
        assertEquals(1000L, agg.get(SourceStatisticsSerializer.columnMinKey("ts")));
        assertEquals(5000L, agg.get(SourceStatisticsSerializer.columnMaxKey("ts")));
        assertNull(agg.get(SourceStatisticsSerializer.columnMinUnservableKey("ts")));
        assertNull(agg.get(SourceStatisticsSerializer.columnMaxUnservableKey("ts")));
        assertEquals(2L, ((Number) agg.get(SourceStatisticsSerializer.columnValueCountKey("ts"))).longValue());
        assertEquals(2L, ((Number) agg.get(SourceStatisticsSerializer.columnNullCountKey("ts"))).longValue());
        assertEquals(1L, agg.get(SourceStatisticsSerializer.columnMinKey("id")));
        assertEquals(9L, agg.get(SourceStatisticsSerializer.columnMaxKey("id")));
        assertEquals(4L, ((Number) agg.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
        assertEquals(4L, ((Number) agg.get(SourceStatisticsSerializer.columnValueCountKey("id"))).longValue());
        assertEquals(0L, ((Number) agg.get(SourceStatisticsSerializer.columnNullCountKey("id"))).longValue());
    }

    public void testFfwFooterAggregateRewritesUnrepresentableColumnAndKeepsWidening() {
        Map<String, Object> drift = ExternalSourceResolver.aggregateFileStatistics(
            List.of(
                fileWithColumn("file:///part-a.parquet", DataType.INTEGER, 1L, 2L),
                fileWithColumn("file:///part-b.parquet", DataType.LONG, -10L, 20L)
            ),
            true
        );
        assertNotNull(drift);
        assertEquals(1L, drift.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertEquals(2L, drift.get(SourceStatisticsSerializer.columnMaxKey("x")));
        assertNull(drift.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
        assertNull(drift.get(SourceStatisticsSerializer.columnMaxUnservableKey("x")));
        assertEquals(2L, ((Number) drift.get(SourceStatisticsSerializer.columnValueCountKey("x"))).longValue());
        assertEquals(2L, ((Number) drift.get(SourceStatisticsSerializer.columnNullCountKey("x"))).longValue());
        assertEquals(4L, ((Number) drift.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());

        Map<String, Object> widen = ExternalSourceResolver.aggregateFileStatistics(
            List.of(
                fileWithColumn("file:///widen/part-a.parquet", DataType.LONG, -10L, 20L),
                fileWithColumn("file:///widen/part-b.parquet", DataType.INTEGER, 1L, 2L)
            ),
            true
        );
        assertNotNull(widen);
        assertEquals(-10L, widen.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertEquals(20L, widen.get(SourceStatisticsSerializer.columnMaxKey("x")));
        assertEquals(4L, ((Number) widen.get(SourceStatisticsSerializer.columnValueCountKey("x"))).longValue());
        assertEquals(0L, ((Number) widen.get(SourceStatisticsSerializer.columnNullCountKey("x"))).longValue());
        assertNull(widen.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
        assertNull(widen.get(SourceStatisticsSerializer.columnMaxUnservableKey("x")));
        assertEquals(4L, ((Number) widen.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
    }

    public void testAlignHarvestWithAnchorTypesRewritesUnrepresentableFooterColumn() {
        Map<String, Object> later = new HashMap<>();
        later.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        later.put(SourceStatisticsSerializer.columnMinKey("x"), -10L);
        later.put(SourceStatisticsSerializer.columnMaxKey("x"), 20L);
        later.put(SourceStatisticsSerializer.columnValueCountKey("x"), 2L);
        later.put(SourceStatisticsSerializer.columnNullCountKey("x"), 0L);
        Map<String, Object> frozen = Map.copyOf(later);

        Map<String, Object> aligned = ExternalSourceResolver.alignHarvestWithAnchorTypes(
            frozen,
            Map.of("x", DataType.LONG),
            Map.of("x", DataType.INTEGER),
            true,
            Set.of(),
            DeclaredTypeCoercions::supports
        );

        assertNotSame(frozen, aligned);
        assertEquals(0L, aligned.get(SourceStatisticsSerializer.columnValueCountKey("x")));
        assertEquals(2L, aligned.get(SourceStatisticsSerializer.columnNullCountKey("x")));
        assertNull(aligned.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertNull(aligned.get(SourceStatisticsSerializer.columnMaxKey("x")));
        assertEquals(-10L, frozen.get(SourceStatisticsSerializer.columnMinKey("x")));
    }

    public void testAlignHarvestWithAnchorTypesEncodesUnsignedLongVersusSigned() {
        Map<String, Object> later = new HashMap<>();
        later.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        later.put(SourceStatisticsSerializer.columnMinKey("x"), 0L);
        later.put(SourceStatisticsSerializer.columnMaxKey("x"), 200L);
        later.put(SourceStatisticsSerializer.columnValueCountKey("x"), 2L);
        later.put(SourceStatisticsSerializer.columnNullCountKey("x"), 0L);

        Map<String, Object> aligned = ExternalSourceResolver.alignHarvestWithAnchorTypes(
            later,
            Map.of("x", DataType.LONG),
            Map.of("x", DataType.UNSIGNED_LONG),
            true,
            Set.of(),
            DeclaredTypeCoercions::supports
        );

        assertEquals(DeclaredTypeCoercions.coerceToUnsignedLong(0L), aligned.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertEquals(DeclaredTypeCoercions.coerceToUnsignedLong(200L), aligned.get(SourceStatisticsSerializer.columnMaxKey("x")));
        assertEquals(2L, ((Number) aligned.get(SourceStatisticsSerializer.columnValueCountKey("x"))).longValue());
    }

    public void testAlignHarvestWithAnchorTypesPoisonsUnsignedExtremaUnderDouble() {
        long encoded1 = DeclaredTypeCoercions.coerceToUnsignedLong(1L);
        long encoded2 = DeclaredTypeCoercions.coerceToUnsignedLong(2L);
        Map<String, Object> harvest = Map.of(
            SourceStatisticsSerializer.STATS_ROW_COUNT,
            2L,
            SourceStatisticsSerializer.columnMinKey("x"),
            encoded1,
            SourceStatisticsSerializer.columnMaxKey("x"),
            encoded2,
            SourceStatisticsSerializer.columnValueCountKey("x"),
            2L,
            SourceStatisticsSerializer.columnNullCountKey("x"),
            0L
        );
        for (boolean implicitNulls : List.of(false, true)) {
            Map<String, Object> aligned = ExternalSourceResolver.alignHarvestWithAnchorTypes(
                harvest,
                Map.of("x", DataType.UNSIGNED_LONG),
                Map.of("x", DataType.DOUBLE),
                implicitNulls,
                Set.of(),
                DeclaredTypeCoercions::supports
            );
            assertNull(aligned.get(SourceStatisticsSerializer.columnMinKey("x")));
            assertNull(aligned.get(SourceStatisticsSerializer.columnMaxKey("x")));
            assertEquals(Boolean.TRUE, aligned.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
            assertEquals(Boolean.TRUE, aligned.get(SourceStatisticsSerializer.columnMaxUnservableKey("x")));
            assertEquals(2L, aligned.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertEquals(2L, aligned.get(SourceStatisticsSerializer.columnValueCountKey("x")));
            assertEquals(0L, aligned.get(SourceStatisticsSerializer.columnNullCountKey("x")));
        }
        assertEquals(encoded1, harvest.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertEquals(encoded2, harvest.get(SourceStatisticsSerializer.columnMaxKey("x")));
    }

    /**
     * A failed unsigned encode invalidates counts as well as extrema: the scan nulls the
     * offending cell, so leaving {@code value_count} would over-count.
     */
    public void testAlignHarvestWithAnchorTypesDropsCountsWhenUnsignedEncodeFails() {
        Map<String, Object> harvest = new HashMap<>();
        harvest.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        harvest.put(SourceStatisticsSerializer.columnMinKey("x"), -10L);
        harvest.put(SourceStatisticsSerializer.columnMaxKey("x"), 200L);
        harvest.put(SourceStatisticsSerializer.columnValueCountKey("x"), 2L);
        harvest.put(SourceStatisticsSerializer.columnNullCountKey("x"), 0L);

        Map<String, Object> aligned = ExternalSourceResolver.alignHarvestWithAnchorTypes(
            Map.copyOf(harvest),
            Map.of("x", DataType.LONG),
            Map.of("x", DataType.UNSIGNED_LONG),
            true,
            Set.of(),
            DeclaredTypeCoercions::supports
        );

        assertNull(aligned.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertNull(aligned.get(SourceStatisticsSerializer.columnMaxKey("x")));
        assertEquals(Boolean.TRUE, aligned.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
        assertEquals(Boolean.TRUE, aligned.get(SourceStatisticsSerializer.columnMaxUnservableKey("x")));
        assertNull("a failed encode invalidates the counts too", aligned.get(SourceStatisticsSerializer.columnValueCountKey("x")));
        assertNull("a failed encode invalidates the counts too", aligned.get(SourceStatisticsSerializer.columnNullCountKey("x")));
        // row_count is the file's shape, not a per-column claim, so it survives.
        assertEquals(2L, ((Number) aligned.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
    }

    public void testAlignHarvestWithAnchorTypesLeavesTextUnrepresentableForFold() {
        Map<String, Object> later = new HashMap<>();
        later.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        later.put(SourceStatisticsSerializer.columnMinKey("x"), -10L);
        later.put(SourceStatisticsSerializer.columnMaxKey("x"), 20L);
        later.put(SourceStatisticsSerializer.columnValueCountKey("x"), 2L);
        later.put(SourceStatisticsSerializer.columnNullCountKey("x"), 0L);
        Map<String, Object> frozen = Map.copyOf(later);

        assertSame(
            frozen,
            ExternalSourceResolver.alignHarvestWithAnchorTypes(
                frozen,
                Map.of("x", DataType.LONG),
                Map.of("x", DataType.INTEGER),
                false,
                Set.of(),
                DeclaredTypeCoercions::supports
            )
        );
    }

    public void testAlignHarvestWithAnchorTypesSkipsDeclaredCoercibleColumn() {
        Map<String, Object> later = new HashMap<>();
        later.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        later.put(SourceStatisticsSerializer.columnMinKey("x"), -10L);
        later.put(SourceStatisticsSerializer.columnMaxKey("x"), 20L);
        later.put(SourceStatisticsSerializer.columnValueCountKey("x"), 2L);
        Map<String, Object> frozen = Map.copyOf(later);

        assertSame(
            frozen,
            ExternalSourceResolver.alignHarvestWithAnchorTypes(
                frozen,
                Map.of("x", DataType.LONG),
                Map.of("x", DataType.INTEGER),
                true,
                Set.of("x"),
                DeclaredTypeCoercions::supports
            )
        );
    }

    /**
     * Text FIRST_FILE_WINS does not whole-column null-fill, so an unrepresentable column's
     * extrema are poisoned and its counts stay unknown.
     */
    public void testFfwTextAggregateSafeMissesUnrepresentableColumn() {
        Map<String, Object> agg = ExternalSourceResolver.aggregateFileStatistics(
            List.of(
                fileWithColumn("file:///part-a.csv", DataType.INTEGER, 1L, 2L),
                fileWithColumn("file:///part-b.csv", DataType.LONG, -10L, 20L)
            ),
            false
        );
        assertNotNull(agg);
        assertNull(agg.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertNull(agg.get(SourceStatisticsSerializer.columnMaxKey("x")));
        assertEquals(Boolean.TRUE, agg.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
        assertEquals(Boolean.TRUE, agg.get(SourceStatisticsSerializer.columnMaxUnservableKey("x")));
        assertNull(agg.get(SourceStatisticsSerializer.columnValueCountKey("x")));
        assertNull(agg.get(SourceStatisticsSerializer.columnNullCountKey("x")));
        assertEquals(4L, ((Number) agg.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
    }

    /**
     * Unsigned extrema use a different in-memory representation than a signed harvest; encode
     * the signed file into the planner domain before the merge so MIN/MAX stay warm.
     */
    public void testFfwFooterAggregateEncodesUnsignedLongVersusSignedExtrema() {
        long encoded0 = DeclaredTypeCoercions.coerceToUnsignedLong(0L);
        long encoded1 = DeclaredTypeCoercions.coerceToUnsignedLong(1L);
        long encoded2 = DeclaredTypeCoercions.coerceToUnsignedLong(2L);
        long encoded200 = DeclaredTypeCoercions.coerceToUnsignedLong(200L);
        Map<String, Object> agg = ExternalSourceResolver.aggregateFileStatistics(
            List.of(
                fileWithColumn("file:///part-a.parquet", DataType.UNSIGNED_LONG, encoded1, encoded2),
                fileWithColumn("file:///part-b.parquet", DataType.LONG, 0L, 200L)
            ),
            true
        );
        assertNotNull(agg);
        assertEquals(encoded0, agg.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertEquals(encoded200, agg.get(SourceStatisticsSerializer.columnMaxKey("x")));
        assertNull(agg.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
        assertNull(agg.get(SourceStatisticsSerializer.columnMaxUnservableKey("x")));
        assertEquals(4L, ((Number) agg.get(SourceStatisticsSerializer.columnValueCountKey("x"))).longValue());
        assertEquals(0L, ((Number) agg.get(SourceStatisticsSerializer.columnNullCountKey("x"))).longValue());
        assertEquals(4L, ((Number) agg.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
    }

    public void testFfwFooterAggregateSafeMissesDeclaredCoercibleColumn() {
        Map<String, Object> agg = ExternalSourceResolver.aggregateFileStatistics(
            List.of(
                fileWithColumn("file:///part-a.parquet", DataType.INTEGER, 1L, 2L),
                fileWithColumn("file:///part-b.parquet", DataType.LONG, -10L, 20L)
            ),
            true,
            Set.of("x")
        );
        assertNotNull(agg);
        assertNull(agg.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertNull(agg.get(SourceStatisticsSerializer.columnMaxKey("x")));
        assertEquals(Boolean.TRUE, agg.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
        assertEquals(Boolean.TRUE, agg.get(SourceStatisticsSerializer.columnMaxUnservableKey("x")));
        assertNull(agg.get(SourceStatisticsSerializer.columnValueCountKey("x")));
        assertNull(agg.get(SourceStatisticsSerializer.columnNullCountKey("x")));
        assertEquals(4L, ((Number) agg.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
    }

    public void testPhysicalDeclaredTypeColumnsUseFileNamesForPathRename() {
        DatasetMapping renamed = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.TRUE, Map.of("y", new DatasetFieldMapping("integer", "x")))
        );
        assertEquals(Set.of("x"), ExternalSourceResolver.physicalDeclaredTypeColumnsOf(renamed));

        DatasetMapping sameName = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.TRUE, Map.of("x", new DatasetFieldMapping("integer", null)))
        );
        assertEquals(Set.of("x"), ExternalSourceResolver.physicalDeclaredTypeColumnsOf(sameName));
        assertEquals(Set.of(), ExternalSourceResolver.physicalDeclaredTypeColumnsOf((DatasetMapping) null));

        Map<String, Object> agg = ExternalSourceResolver.aggregateFileStatistics(
            List.of(
                fileWithColumn("file:///part-a.parquet", DataType.INTEGER, 1L, 2L),
                fileWithColumn("file:///part-b.parquet", DataType.LONG, -10L, 20L)
            ),
            true,
            ExternalSourceResolver.physicalDeclaredTypeColumnsOf(renamed)
        );
        assertNotNull(agg);
        assertNull(agg.get(SourceStatisticsSerializer.columnValueCountKey("x")));
        assertNull(agg.get(SourceStatisticsSerializer.columnNullCountKey("x")));
        assertEquals(Boolean.TRUE, agg.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
        assertEquals(Boolean.TRUE, agg.get(SourceStatisticsSerializer.columnMaxUnservableKey("x")));
    }

    public void testFfwFooterAggregatePoisonsUnsignedExtremaUnderDoubleAnchor() {
        long encoded1 = DeclaredTypeCoercions.coerceToUnsignedLong(1L);
        long encoded2 = DeclaredTypeCoercions.coerceToUnsignedLong(2L);
        Map<String, Object> agg = ExternalSourceResolver.aggregateFileStatistics(
            List.of(
                fileWithAllNullColumn("file:///part-a.parquet", DataType.DOUBLE),
                fileWithColumn("file:///part-b.parquet", DataType.UNSIGNED_LONG, encoded1, encoded2)
            ),
            true
        );
        assertNotNull(agg);
        assertNull(agg.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertNull(agg.get(SourceStatisticsSerializer.columnMaxKey("x")));
        assertEquals(Boolean.TRUE, agg.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
        assertEquals(Boolean.TRUE, agg.get(SourceStatisticsSerializer.columnMaxUnservableKey("x")));
        assertEquals(2L, ((Number) agg.get(SourceStatisticsSerializer.columnValueCountKey("x"))).longValue());
        assertEquals(2L, ((Number) agg.get(SourceStatisticsSerializer.columnNullCountKey("x"))).longValue());
        assertEquals(4L, ((Number) agg.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
    }

    public void testFfwFooterAggregateDropsCountsWhenUnsignedEncodeFails() {
        long encoded1 = DeclaredTypeCoercions.coerceToUnsignedLong(1L);
        long encoded2 = DeclaredTypeCoercions.coerceToUnsignedLong(2L);
        Map<String, Object> agg = ExternalSourceResolver.aggregateFileStatistics(
            List.of(
                fileWithColumn("file:///part-a.parquet", DataType.UNSIGNED_LONG, encoded1, encoded2),
                fileWithColumn("file:///part-b.parquet", DataType.LONG, -10L, 200L)
            ),
            true
        );
        assertNotNull(agg);
        assertNull(agg.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertNull(agg.get(SourceStatisticsSerializer.columnMaxKey("x")));
        assertEquals(Boolean.TRUE, agg.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
        assertEquals(Boolean.TRUE, agg.get(SourceStatisticsSerializer.columnMaxUnservableKey("x")));
        assertNull(agg.get(SourceStatisticsSerializer.columnValueCountKey("x")));
        assertNull(agg.get(SourceStatisticsSerializer.columnNullCountKey("x")));
        assertEquals(4L, ((Number) agg.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());

        Map<String, Object> rawLaterFile = new HashMap<>();
        rawLaterFile.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        rawLaterFile.put(SourceStatisticsSerializer.columnMinKey("x"), -10L);
        rawLaterFile.put(SourceStatisticsSerializer.columnMaxKey("x"), 200L);
        rawLaterFile.put(SourceStatisticsSerializer.columnValueCountKey("x"), 2L);
        rawLaterFile.put(SourceStatisticsSerializer.columnNullCountKey("x"), 0L);
        Map<String, Object> aligned = SourceStatisticsSerializer.alignHarvestWithFold(rawLaterFile, agg);
        assertNull(aligned.get(SourceStatisticsSerializer.columnValueCountKey("x")));
        assertNull(aligned.get(SourceStatisticsSerializer.columnNullCountKey("x")));
        assertEquals(Boolean.TRUE, aligned.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
        assertEquals(Boolean.TRUE, aligned.get(SourceStatisticsSerializer.columnMaxUnservableKey("x")));
    }

    public void testFfwTextAggregateDropsCountsWhenExtremaLeavePlannerDomain() {
        long encoded1 = DeclaredTypeCoercions.coerceToUnsignedLong(1L);
        long encoded2 = DeclaredTypeCoercions.coerceToUnsignedLong(2L);
        Map<String, Object> agg = ExternalSourceResolver.aggregateFileStatistics(
            List.of(
                fileWithColumn("file:///part-a.csv", DataType.UNSIGNED_LONG, encoded1, encoded2),
                fileWithColumn("file:///part-b.csv", DataType.LONG, 0L, 200L)
            ),
            false
        );
        assertNotNull(agg);
        assertNull(agg.get(SourceStatisticsSerializer.columnMinKey("x")));
        assertNull(agg.get(SourceStatisticsSerializer.columnMaxKey("x")));
        assertEquals(Boolean.TRUE, agg.get(SourceStatisticsSerializer.columnMinUnservableKey("x")));
        assertEquals(Boolean.TRUE, agg.get(SourceStatisticsSerializer.columnMaxUnservableKey("x")));
        assertNull(agg.get(SourceStatisticsSerializer.columnValueCountKey("x")));
        assertNull(agg.get(SourceStatisticsSerializer.columnNullCountKey("x")));
        assertEquals(4L, ((Number) agg.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
    }

    /**
     * The UNION_BY_NAME reconciliation aggregate must safe-miss a text-format column that a widening pin retyped. Its
     * cached per-file stats were harvested at the narrower read type (a solo narrow read shares the read-schema-blind
     * cache entry), so under {@code null_field} the pinned column's extrema are poisoned and its value/null counts
     * dropped, while a non-pinned column and the shared row count still fold normally. Without the boundary the fold
     * would serve the narrow read's stale {@code max} (here 20) as the widened column's MAX, a silent wrong answer.
     */
    public void testReconcileAggregatePoisonsPinnedColumnUnderNullField() {
        StoragePath pathA = StoragePath.of("s3://bucket/a.csv");
        StoragePath pathB = StoragePath.of("s3://bucket/b.csv");

        Map<String, Object> flatA = new HashMap<>();
        flatA.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 3L);
        flatA.put(SourceStatisticsSerializer.columnMinKey("val"), 1L);
        flatA.put(SourceStatisticsSerializer.columnMaxKey("val"), 20L);
        flatA.put(SourceStatisticsSerializer.columnValueCountKey("val"), 3L);
        flatA.put(SourceStatisticsSerializer.columnNullCountKey("val"), 0L);
        flatA.put(SourceStatisticsSerializer.columnMinKey("id"), 1L);
        flatA.put(SourceStatisticsSerializer.columnMaxKey("id"), 3L);

        Map<String, Object> flatB = new HashMap<>();
        flatB.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        flatB.put(SourceStatisticsSerializer.columnMinKey("val"), -5L);
        flatB.put(SourceStatisticsSerializer.columnMaxKey("val"), 100L);
        flatB.put(SourceStatisticsSerializer.columnValueCountKey("val"), 2L);
        flatB.put(SourceStatisticsSerializer.columnNullCountKey("val"), 0L);
        flatB.put(SourceStatisticsSerializer.columnMinKey("id"), 4L);
        flatB.put(SourceStatisticsSerializer.columnMaxKey("id"), 5L);

        List<DatasetField> longSchema = List.of(attr("val", DataType.LONG), attr("id", DataType.LONG));
        Map<StoragePath, SourceMetadata> allMetadata = new LinkedHashMap<>();
        allMetadata.put(pathA, new SimpleSourceMetadata(longSchema, "csv", pathA.toString(), null, null, flatA, null));
        allMetadata.put(pathB, new SimpleSourceMetadata(longSchema, "csv", pathB.toString(), null, null, flatB, null));

        Map<String, DataType> reconciledTypes = Map.of("val", DataType.LONG, "id", DataType.LONG);
        Map<StoragePath, Map<String, DataType>> perFileTypes = new HashMap<>();
        perFileTypes.put(pathA, Map.of("val", DataType.LONG, "id", DataType.LONG));
        perFileTypes.put(pathB, Map.of("val", DataType.LONG, "id", DataType.LONG));
        // a.csv's val was inferred INTEGER and pinned to LONG; b.csv was already LONG (not pinned).
        Map<StoragePath, Set<String>> perFilePinnedColumns = Map.of(pathA, Set.of("val"));

        Map<String, Object> agg = ExternalSourceResolver.aggregateFileStatistics(
            listingOf(pathA, pathB),
            allMetadata,
            perFileTypes,
            reconciledTypes,
            perFilePinnedColumns,
            false, // null_field keeps rows, so row count stays trustworthy
            false  // csv does not fold an absent column as implicit null (irrelevant here: every column present)
        );

        assertNotNull(agg);
        // Pinned "val" is untrustworthy -> extrema poisoned (value dropped, unservable marker set) -> MIN/MAX(val) safe-miss.
        assertNull(agg.get(SourceStatisticsSerializer.columnMinKey("val")));
        assertNull(agg.get(SourceStatisticsSerializer.columnMaxKey("val")));
        assertEquals(Boolean.TRUE, agg.get(SourceStatisticsSerializer.columnMinUnservableKey("val")));
        assertEquals(Boolean.TRUE, agg.get(SourceStatisticsSerializer.columnMaxUnservableKey("val")));
        // ... and its value count is dropped, so COUNT(val) safe-misses rather than serving a subset count.
        assertNull(agg.get(SourceStatisticsSerializer.columnValueCountKey("val")));
        // Row count folds normally under null_field (the row is kept, only the cell nulls).
        assertEquals(5L, ((Number) agg.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
        // Non-pinned "id" folds normally.
        assertEquals(1L, ((Number) agg.get(SourceStatisticsSerializer.columnMinKey("id"))).longValue());
        assertEquals(5L, ((Number) agg.get(SourceStatisticsSerializer.columnMaxKey("id"))).longValue());
    }

    /**
     * Under {@code skip_row} a narrow-read parse failure on a pinned column drops the whole row, so the pinned file's
     * cached row count is short too. Dropping it forces the entire aggregate to safe-miss ({@code mergeStatistics}
     * requires a numeric row count from every file), so even {@code COUNT(*)} re-scans rather than serving an undercount.
     */
    public void testReconcileAggregateDropsRowCountForPinnedColumnUnderSkipRow() {
        StoragePath pathA = StoragePath.of("s3://bucket/a.csv");
        StoragePath pathB = StoragePath.of("s3://bucket/b.csv");

        Map<String, Object> flatA = new HashMap<>();
        flatA.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 3L);
        flatA.put(SourceStatisticsSerializer.columnMinKey("val"), 1L);
        flatA.put(SourceStatisticsSerializer.columnMaxKey("val"), 20L);

        Map<String, Object> flatB = new HashMap<>();
        flatB.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        flatB.put(SourceStatisticsSerializer.columnMinKey("val"), -5L);
        flatB.put(SourceStatisticsSerializer.columnMaxKey("val"), 100L);

        List<DatasetField> longSchema = List.of(attr("val", DataType.LONG));
        Map<StoragePath, SourceMetadata> allMetadata = new LinkedHashMap<>();
        allMetadata.put(pathA, new SimpleSourceMetadata(longSchema, "csv", pathA.toString(), null, null, flatA, null));
        allMetadata.put(pathB, new SimpleSourceMetadata(longSchema, "csv", pathB.toString(), null, null, flatB, null));

        Map<String, DataType> reconciledTypes = Map.of("val", DataType.LONG);
        Map<StoragePath, Map<String, DataType>> perFileTypes = new HashMap<>();
        perFileTypes.put(pathA, Map.of("val", DataType.LONG));
        perFileTypes.put(pathB, Map.of("val", DataType.LONG));
        Map<StoragePath, Set<String>> perFilePinnedColumns = Map.of(pathA, Set.of("val"));

        Map<String, Object> agg = ExternalSourceResolver.aggregateFileStatistics(
            listingOf(pathA, pathB),
            allMetadata,
            perFileTypes,
            reconciledTypes,
            perFilePinnedColumns,
            true, // skip_row: a dropped row makes a.csv's cached row count untrustworthy
            false
        );

        assertNull(agg);
    }

    public void testStatsFileTypesOfPrefersInferredTypesOverPinnedFileSchema() {
        SchemaReconciliation.FileSchemaInfo pinned = new SchemaReconciliation.FileSchemaInfo(
            new ExternalSchema(List.of(attr("val", DataType.DOUBLE))),
            null,
            null,
            Map.of("val", DataType.LONG)
        );
        assertEquals(Map.of("val", DataType.LONG), ExternalSourceResolver.statsFileTypesOf(pinned));

        SchemaReconciliation.FileSchemaInfo nothingRetyped = new SchemaReconciliation.FileSchemaInfo(
            new ExternalSchema(List.of(attr("val", DataType.LONG))),
            null,
            null
        );
        assertEquals(Map.of("val", DataType.LONG), ExternalSourceResolver.statsFileTypesOf(nothingRetyped));
    }

    public void testPinnedColumnsOfTreatsFirstFileWinsAnchorPinAsPinned() {
        ExternalSchema anchorPinned = new ExternalSchema(List.of(attr("x", DataType.INTEGER), attr("keep", DataType.KEYWORD)));

        // The anchor cannot represent LONG, so the scan nulls x; the harvest describes the file's own LONG read.
        SchemaReconciliation.FileSchemaInfo unrepresentable = new SchemaReconciliation.FileSchemaInfo(
            anchorPinned,
            null,
            null,
            Map.of("x", DataType.LONG, "keep", DataType.KEYWORD)
        );
        assertEquals(Set.of("x"), ExternalSourceResolver.pinnedColumnsOf(unrepresentable));

        // A widening file is kept by the read but still coerced away from its harvest type.
        SchemaReconciliation.FileSchemaInfo widening = new SchemaReconciliation.FileSchemaInfo(
            new ExternalSchema(List.of(attr("x", DataType.LONG))),
            null,
            null,
            Map.of("x", DataType.INTEGER)
        );
        assertEquals(Set.of("x"), ExternalSourceResolver.pinnedColumnsOf(widening));

        // A file that matches the anchor is read at its own type: nothing to strip, so uniform globs are unaffected.
        SchemaReconciliation.FileSchemaInfo agrees = new SchemaReconciliation.FileSchemaInfo(
            anchorPinned,
            null,
            null,
            Map.of("x", DataType.INTEGER, "keep", DataType.KEYWORD)
        );
        assertEquals(Set.of(), ExternalSourceResolver.pinnedColumnsOf(agrees));
    }

    public void testFirstFileWinsPopulatesPerFileInferredTypes() throws Exception {
        String anchorPath = "s3://bucket/data/a.parquet";
        String driftPath = "s3://bucket/data/b.parquet";
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put(anchorPath, List.of(attr("x", DataType.INTEGER)));
        schemasByPath.put(driftPath, List.of(attr("x", DataType.LONG)));
        Map<String, Long> rowCounts = Map.of(anchorPath, 2L, driftPath, 2L);

        ExternalSourceResolution resolution = resolveMultiFileWithStats(
            "s3://bucket/data/*.parquet",
            schemasByPath,
            rowCounts,
            List.of(entry(anchorPath, 100), entry(driftPath, 200)),
            configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS)
        );

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/*.parquet");
        assertNotNull(resolved);
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = resolved.schemaMap();
        assertEquals(2, schemaMap.size());

        SchemaReconciliation.FileSchemaInfo anchorInfo = schemaMap.get(StoragePath.of(anchorPath));
        assertNotNull(anchorInfo);
        assertEquals(Map.of("x", DataType.INTEGER), anchorInfo.inferredTypes());
        assertEquals("the anchor is read at its own type", Set.of(), ExternalSourceResolver.pinnedColumnsOf(anchorInfo));

        SchemaReconciliation.FileSchemaInfo driftInfo = schemaMap.get(StoragePath.of(driftPath));
        assertNotNull(driftInfo);
        assertEquals("the drifting file keeps its own LONG footer type", Map.of("x", DataType.LONG), driftInfo.inferredTypes());
        assertEquals(Set.of("x"), ExternalSourceResolver.pinnedColumnsOf(driftInfo));
    }

    // ===== Stats partial / file-count flag tests =====

    /**
     * Invariant: every schema-resolution mode marks stats as partial when at least one file
     * lacks statistics. {@code STATS_PARTIAL} is what tells downstream operators that aggregated
     * stats are incomplete and must not be trusted for shortcuts like {@code canSkipSplitDiscovery}.
     * Parameterized over {@link #MULTI_FILE_STRATEGIES} so any future {@code SchemaResolution}
     * value inherits the invariant by construction.
     */
    public void testMultiFileStatsPartialFlagPerStrategy() throws Exception {
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/a.parquet", schema);
        schemasByPath.put("s3://bucket/data/b.parquet", schema);

        List<StorageEntry> listing = List.of(entry("s3://bucket/data/a.parquet", 100), entry("s3://bucket/data/b.parquet", 200));

        for (FormatReader.SchemaResolution strategy : MULTI_FILE_STRATEGIES) {
            ExternalSourceResolution resolution = resolveMultiFileWithConfig(
                "s3://bucket/data/*.parquet",
                schemasByPath,
                listing,
                configFor(strategy)
            );
            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/*.parquet");
            assertNotNull("[" + strategy + "] resolved source must not be null", resolved);
            Object partial = resolved.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL);
            assertEquals("[" + strategy + "] STATS_PARTIAL must be true when not every file reports statistics", Boolean.TRUE, partial);
        }
    }

    /**
     * Invariant: every schema-resolution mode stamps {@code STATS_FILE_COUNT} into the resolved
     * source metadata. {@code ComputeService#canSkipSplitDiscovery} reads this field to short-circuit
     * aggregate pushdown (COUNT/MIN/MAX) without scanning row groups; missing it forces Phase-2
     * split discovery to run even when the answer is in metadata. Parameterized over
     * {@link #MULTI_FILE_STRATEGIES} so any new mode inherits the invariant by construction.
     */
    public void testMultiFileFileCountPerStrategy() throws Exception {
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/a.parquet", schema);
        schemasByPath.put("s3://bucket/data/b.parquet", schema);
        schemasByPath.put("s3://bucket/data/c.parquet", schema);

        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/a.parquet", 100),
            entry("s3://bucket/data/b.parquet", 200),
            entry("s3://bucket/data/c.parquet", 300)
        );

        for (FormatReader.SchemaResolution strategy : MULTI_FILE_STRATEGIES) {
            ExternalSourceResolution resolution = resolveMultiFileWithConfig(
                "s3://bucket/data/*.parquet",
                schemasByPath,
                listing,
                configFor(strategy)
            );
            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/*.parquet");
            assertNotNull("[" + strategy + "] resolved source must not be null", resolved);
            Object fileCount = resolved.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_FILE_COUNT);
            assertEquals("[" + strategy + "] STATS_FILE_COUNT must equal the number of discovered files", 3L, fileCount);
        }
    }

    /**
     * FFW resolution must populate schemaMap with one identity-mapped FileSchemaInfo entry per
     * discovered file, each carrying the anchor schema verbatim. Closest-layer assertion that the
     * planner's per-file pinning is wired correctly: this is what {@code FileSplitProvider} reads
     * to bake {@code FileSplit.readSchema} for every split, which in turn pins the reader.
     */
    public void testFirstFileWinsPopulatesSchemaMapForEveryFile() throws Exception {
        List<DatasetField> anchorSchema = List.of(attr("col0", DataType.KEYWORD), attr("col1", DataType.INTEGER));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/a.parquet", anchorSchema);
        schemasByPath.put("s3://bucket/data/b.parquet", List.of(attr("col0", DataType.INTEGER), attr("col1", DataType.INTEGER)));
        schemasByPath.put("s3://bucket/data/c.parquet", List.of(attr("col0", DataType.INTEGER), attr("col1", DataType.KEYWORD)));

        ExternalSourceResolution resolution = resolveMultiFileWithConfig(
            "s3://bucket/data/*.parquet",
            schemasByPath,
            List.of(
                entry("s3://bucket/data/a.parquet", 100),
                entry("s3://bucket/data/b.parquet", 200),
                entry("s3://bucket/data/c.parquet", 300)
            ),
            configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS)
        );

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/*.parquet");
        assertNotNull(resolved);
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = resolved.schemaMap();
        assertEquals("schemaMap must have one entry per matched file", 3, schemaMap.size());
        for (Map.Entry<StoragePath, SchemaReconciliation.FileSchemaInfo> e : schemaMap.entrySet()) {
            assertEquals(
                "every FFW per-file entry carries the anchor schema verbatim, regardless of the file's own inference",
                anchorSchema,
                e.getValue().fileSchema().attributes()
            );
            ColumnMapping mapping = e.getValue().mapping();
            assertNotNull("FFW entries carry an identity ColumnMapping", mapping);
            assertTrue("FFW per-file mapping is identity", mapping.isIdentity());
            assertEquals(
                "identity mapping matches anchor schema width",
                new ColumnMapping(identityIndex(anchorSchema.size()), null),
                mapping
            );
        }
    }

    /**
     * FFW donor is {@code listing.path(0)} after the expander's order, not a second lex-min pass.
     * A LIST that is not lexicographic must keep the first listed file as the schema.
     */
    public void testFirstFileWinsDonorIsListingPathZero() throws Exception {
        List<DatasetField> schemaZ = List.of(attr("wide", DataType.INTEGER));
        List<DatasetField> schemaA = List.of(attr("narrow", DataType.KEYWORD));
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/z.parquet", schemaZ);
        schemasByPath.put("s3://bucket/data/a.parquet", schemaA);

        ExternalSourceResolution resolution = resolveMultiFileWithConfig(
            "s3://bucket/data/*.parquet",
            schemasByPath,
            List.of(entry("s3://bucket/data/z.parquet", 100), entry("s3://bucket/data/a.parquet", 200)),
            configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS)
        );
        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/*.parquet");
        assertEquals("wide", resolved.metadata().schema().get(0).name());
    }

    /**
     * Dedicated schema file then a recursive events glob, under FFW omitted knobs: the named file
     * is {@code listing.path(0)} and its wide schema is pinned onto every glob file.
     */
    public void testFfwSchemaFileThenRecursiveGlobPinsSchemaOnEveryFile() throws Exception {
        assertFfwDedicatedSchemaFileAndRecursiveGlob(
            "s3://bucket/my_schema.parquet,s3://bucket/events/" + "**/*.parquet",
            configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS)
        );
    }

    /**
     * Recursive events glob then a schema file, with {@code list}+{@code desc}: reverse concat so
     * the last named file is the FFW donor, still pinned onto every glob file.
     */
    public void testFfwRecursiveGlobThenSchemaFileListDescPinsSchemaOnEveryFile() throws Exception {
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        config.put(FileOrderConfig.CONFIG_FILE_SORT_BY, "list");
        config.put(FileOrderConfig.CONFIG_FILE_ORDER, "desc");
        assertFfwDedicatedSchemaFileAndRecursiveGlob("s3://bucket/events/" + "**/*.parquet,s3://bucket/my_schema.parquet", config);
    }

    public void testFileSortByOnUnionByNameIsRejectedAtResolve() {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER));
        Map<String, List<DatasetField>> schemasByPath = Map.of("s3://bucket/data/a.parquet", schema);
        Map<String, Object> config = new HashMap<>();
        config.put("schema_resolution", "union_by_name");
        config.put("file_sort_by", "list");
        Exception ex = expectThrows(
            Exception.class,
            () -> resolveMultiFileWithConfig(
                "s3://bucket/data/*.parquet",
                schemasByPath,
                List.of(entry("s3://bucket/data/a.parquet", 100)),
                config
            )
        );
        Exception e = ex;
        assertThat(e.getMessage(), containsString("file_sort_by"));
        assertThat(e.getMessage(), containsString("file_order"));
        assertThat(e.getMessage(), containsString("first_file_wins"));
    }

    /**
     * The schemaMap contract differs by code path and is asserted here under both:
     * <ul>
     *   <li>FFW: every entry's {@code fileSchema} is the anchor's schema <em>verbatim</em>
     *       (the planner pins the anchor down for every split), and the mapping is identity.</li>
     *   <li>UNION_BY_NAME: every entry's {@code fileSchema} is the file's own schema, and the
     *       mapping rewrites the unified schema into that file's local layout — including
     *       {@code -1} placeholders for columns the file is missing.</li>
     * </ul>
     * <p>
     * Schemas here are intentionally compatible (no widening conflicts) so the UBN path can
     * actually run end-to-end; type-conflict rejection is covered by SchemaReconciliationTests.
     */
    public void testMultiFileSchemaMapContractPerStrategy() throws Exception {
        List<DatasetField> anchorSchema = List.of(attr("col0", DataType.KEYWORD), attr("col1", DataType.INTEGER));
        List<DatasetField> schemaB = List.of(attr("col0", DataType.KEYWORD), attr("col1", DataType.INTEGER), attr("col2", DataType.LONG));
        List<DatasetField> schemaC = List.of(attr("col0", DataType.KEYWORD));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/a.parquet", anchorSchema);
        schemasByPath.put("s3://bucket/data/b.parquet", schemaB);
        schemasByPath.put("s3://bucket/data/c.parquet", schemaC);

        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/a.parquet", 100),
            entry("s3://bucket/data/b.parquet", 200),
            entry("s3://bucket/data/c.parquet", 300)
        );

        for (FormatReader.SchemaResolution strategy : MULTI_FILE_STRATEGIES) {
            ExternalSourceResolution resolution = resolveMultiFileWithConfig(
                "s3://bucket/data/*.parquet",
                schemasByPath,
                listing,
                configFor(strategy)
            );

            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/*.parquet");
            assertNotNull("[" + strategy + "] resolved source must not be null", resolved);
            Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = resolved.schemaMap();
            assertEquals("[" + strategy + "] schemaMap must have one entry per matched file", 3, schemaMap.size());

            if (strategy == FormatReader.SchemaResolution.FIRST_FILE_WINS) {
                // FFW pins the anchor schema down for every file with an identity mapping.
                for (Map.Entry<StoragePath, SchemaReconciliation.FileSchemaInfo> e : schemaMap.entrySet()) {
                    assertEquals(
                        "[FFW] " + e.getKey() + ": entry must carry the anchor schema verbatim",
                        anchorSchema,
                        e.getValue().fileSchema().attributes()
                    );
                    ColumnMapping mapping = e.getValue().mapping();
                    assertNotNull("[FFW] " + e.getKey() + ": ColumnMapping must be set", mapping);
                    assertEquals(
                        "[FFW] " + e.getKey() + ": identity mapping length matches anchor schema width",
                        anchorSchema.size(),
                        mapping.width()
                    );
                    for (int i = 0; i < mapping.width(); i++) {
                        assertEquals("[FFW] " + e.getKey() + ": localIndex(" + i + ") = " + i, i, mapping.localIndex(i));
                        assertNull("[FFW] " + e.getKey() + ": no casts at position " + i, mapping.cast(i));
                    }
                }
            } else {
                // UNION_BY_NAME: each entry's fileSchema is the file's own schema, and the
                // mapping rewrites the unified schema [col0, col1, col2] into the file's local
                // column order, with -1 for columns the file is missing. _file.* columns are no
                // longer auto-attached, so the metadata schema is exactly the data columns.
                List<String> expectedDataColumns = List.of("col0", "col1", "col2");
                List<DatasetField> unifiedSchema = resolved.metadata().schema();
                assertEquals("[" + strategy + "] unified schema width", expectedDataColumns.size(), unifiedSchema.size());
                List<String> dataColumnNames = unifiedSchema.stream().limit(expectedDataColumns.size()).map(DatasetField::name).toList();
                assertEquals("[" + strategy + "] unified data columns", expectedDataColumns, dataColumnNames);

                Map<String, int[]> expectedLocalIndices = Map.of(
                    "s3://bucket/data/a.parquet",
                    new int[] { 0, 1, -1 },
                    "s3://bucket/data/b.parquet",
                    new int[] { 0, 1, 2 },
                    "s3://bucket/data/c.parquet",
                    new int[] { 0, -1, -1 }
                );
                Map<String, List<DatasetField>> expectedFileSchemas = Map.of(
                    "s3://bucket/data/a.parquet",
                    anchorSchema,
                    "s3://bucket/data/b.parquet",
                    schemaB,
                    "s3://bucket/data/c.parquet",
                    schemaC
                );

                for (Map.Entry<StoragePath, SchemaReconciliation.FileSchemaInfo> e : schemaMap.entrySet()) {
                    String pathStr = e.getKey().toString();
                    List<DatasetField> expectedSchema = expectedFileSchemas.get(pathStr);
                    List<DatasetField> actualSchema = e.getValue().fileSchema().attributes();
                    assertEquals("[" + strategy + "] " + pathStr + ": fileSchema width", expectedSchema.size(), actualSchema.size());
                    for (int c = 0; c < expectedSchema.size(); c++) {
                        assertEquals(
                            "[" + strategy + "] " + pathStr + ": fileSchema column " + c,
                            expectedSchema.get(c),
                            actualSchema.get(c)
                        );
                    }
                    ColumnMapping mapping = e.getValue().mapping();
                    assertNotNull("[" + strategy + "] " + pathStr + ": ColumnMapping must be set", mapping);
                    int[] expected = expectedLocalIndices.get(pathStr);
                    // Mapping covers data columns only; virtual file-metadata columns are added
                    // post-read via VirtualColumnIterator and are not part of the per-file mapping.
                    assertEquals(
                        "[" + strategy + "] " + pathStr + ": mapping width = unified data column count",
                        expectedDataColumns.size(),
                        mapping.width()
                    );
                    for (int i = 0; i < mapping.width(); i++) {
                        assertEquals("[" + strategy + "] " + pathStr + ": localIndex(" + i + ")", expected[i], mapping.localIndex(i));
                        // No type drift in this fixture → no casts under UBN.
                        assertNull("[" + strategy + "] " + pathStr + ": no casts at position " + i, mapping.cast(i));
                    }
                }
                if (strategy == FormatReader.SchemaResolution.UNION_BY_NAME) {
                    DatasetField col0a = schemaMap.get(StoragePath.of("s3://bucket/data/a.parquet")).fileSchema().attributes().get(0);
                    DatasetField col0c = schemaMap.get(StoragePath.of("s3://bucket/data/c.parquet")).fileSchema().attributes().get(0);
                    assertSame("UNION_BY_NAME shares col0 across files a and c", col0a, col0c);
                }
            }
        }
    }

    /**
     * A single-file glob match must never set STATS_PARTIAL: there are no other files whose
     * statistics could be missing. Holds under both code paths — FFW skips the
     * multi-file stats branch entirely; UBN's reconciliation aggregates the single file's
     * (empty) stats and leaves the flag absent.
     */
    public void testSingleFileGlobDoesNotSetStatsPartialAcrossStrategies() throws Exception {
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/only.parquet", schema);

        for (FormatReader.SchemaResolution strategy : MULTI_FILE_STRATEGIES) {
            ExternalSourceResolution resolution = resolveMultiFileWithConfig(
                "s3://bucket/data/*.parquet",
                schemasByPath,
                List.of(entry("s3://bucket/data/only.parquet", 100)),
                configFor(strategy)
            );

            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/*.parquet");
            assertNotNull("[" + strategy + "] resolved source must not be null", resolved);
            assertNull(
                "[" + strategy + "] STATS_PARTIAL must be absent for single-file matches",
                resolved.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL)
            );
        }
    }

    /**
     * When every file provides per-file row counts, every code path must produce the same
     * aggregated row count (sum across files), must not flag the stats as partial, and must
     * stamp {@code STATS_FILE_COUNT}. The cross-mode {@code STATS_FILE_COUNT} invariant is
     * pinned separately by {@link #testMultiFileFileCountPerStrategy}; here we assert all
     * three (row count + not-partial + file count) together for the stats-available case.
     */
    public void testMultiFileAggregatesRowCountAcrossStrategiesWhenStatsAvailable() throws Exception {
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/a.parquet", schema);
        schemasByPath.put("s3://bucket/data/b.parquet", schema);
        schemasByPath.put("s3://bucket/data/c.parquet", schema);

        Map<String, Long> rowCountsByPath = new HashMap<>();
        rowCountsByPath.put("s3://bucket/data/a.parquet", 1000L);
        rowCountsByPath.put("s3://bucket/data/b.parquet", 2000L);
        rowCountsByPath.put("s3://bucket/data/c.parquet", 3000L);

        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/a.parquet", 100),
            entry("s3://bucket/data/b.parquet", 200),
            entry("s3://bucket/data/c.parquet", 300)
        );

        for (FormatReader.SchemaResolution strategy : MULTI_FILE_STRATEGIES) {
            ExternalSourceResolution resolution = resolveMultiFileWithStats(
                "s3://bucket/data/*.parquet",
                schemasByPath,
                rowCountsByPath,
                listing,
                configFor(strategy)
            );

            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/*.parquet");
            assertNotNull("[" + strategy + "] resolved source must not be null", resolved);
            Map<String, Object> meta = resolved.metadata().sourceMetadata();
            assertEquals("[" + strategy + "] aggregated row count", 6000L, meta.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertNull(
                "[" + strategy + "] STATS_PARTIAL must be absent when every file has stats",
                meta.get(SourceStatisticsSerializer.STATS_PARTIAL)
            );
            assertEquals(
                "[" + strategy + "] enrichWithFileCount must populate STATS_FILE_COUNT",
                3L,
                meta.get(SourceStatisticsSerializer.STATS_FILE_COUNT)
            );
        }
    }

    // ===== Deferred eager-stats (requiresStats gating) tests =====

    /**
     * Defer path (non-cacheable): a multi-file FFW resolve with an empty (non-null)
     * {@code pathsRequiringStats} set reads only the anchor footer (1 metadata read), keeps
     * {@code STATS_FILE_COUNT}, and marks stats partial — exactly the state the failed-aggregation
     * fallback produces, so downstream consumers already handle it.
     */
    public void testFirstFileWinsDefersFooterReadsWhenStatsNotRequired() throws Exception {
        AtomicInteger metadataReads = new AtomicInteger();
        ExternalSourceResolution resolution = resolveFfwWithRequirement(threeFileStats(), metadataReads, Set.of(), null);

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, GLOB);
        assertNotNull(resolved);
        assertEquals("defer must read only the anchor footer", 1, metadataReads.get());
        Map<String, Object> meta = resolved.metadata().sourceMetadata();
        assertEquals("deferred stats must be partial", Boolean.TRUE, meta.get(SourceStatisticsSerializer.STATS_PARTIAL));
        assertEquals("file count is preserved on defer", 3L, meta.get(SourceStatisticsSerializer.STATS_FILE_COUNT));
        // The anchor's own (single-file) stats remain embedded, but STATS_PARTIAL flags them as not
        // representative of the whole glob, so downstream never consumes them as global stats
        // (see testDeferredMetadataNeverConsumedAsGlobalStats). They are NOT the aggregated total.
        assertEquals("anchor-only row count, not the 6000 aggregate", 1000L, meta.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
    }

    /**
     * Eager path (non-cacheable): when the path is in {@code pathsRequiringStats}, every file footer
     * is read (anchor schema + N stats reads) and the aggregated global stats are complete
     * (no {@code STATS_PARTIAL}).
     */
    public void testFirstFileWinsEagerlyReadsFootersWhenStatsRequired() throws Exception {
        AtomicInteger metadataReads = new AtomicInteger();
        ExternalSourceResolution resolution = resolveFfwWithRequirement(threeFileStats(), metadataReads, Set.of(GLOB), null);

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, GLOB);
        assertNotNull(resolved);
        // anchor schema read (1) + per-file stats reads across all 3 files (3) = 4.
        assertEquals("eager must read the anchor footer plus all file footers", 4, metadataReads.get());
        Map<String, Object> meta = resolved.metadata().sourceMetadata();
        assertNull("eager stats are complete, not partial", meta.get(SourceStatisticsSerializer.STATS_PARTIAL));
        assertEquals("aggregated row count across all files", 6000L, meta.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        assertEquals("file count is stamped on eager too", 3L, meta.get(SourceStatisticsSerializer.STATS_FILE_COUNT));
    }

    /**
     * No row counts (the text shape) kills the fold on the first file, and a non-cacheable provider leaves
     * nothing to warm, so the gather drains. {@link #testFirstFileWinsEagerlyReadsFootersWhenStatsRequired}
     * is the footer control at 4 reads on the same listing. The direct executor makes this serial, so it pins
     * the one-extra-read case; production dispatches up to DEFAULT_METADATA_READ_CONCURRENCY before the
     * first result lands.
     */
    public void testStatsGatherStopsOnceTheFoldIsDeadAndNothingWillBeCached() throws Exception {
        AtomicInteger metadataReads = new AtomicInteger();
        ThreeFileStats withoutRowCounts = new ThreeFileStats(threeFileSchemas(), Map.of());
        ExternalSourceResolution resolution = resolveFfwWithRequirement(withoutRowCounts, metadataReads, Set.of(GLOB), null);

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, GLOB);
        assertNotNull(resolved);
        assertEquals("anchor footer plus the single read that kills the fold", 2, metadataReads.get());
        Map<String, Object> meta = resolved.metadata().sourceMetadata();
        assertEquals("an unfinished fold leaves stats partial", Boolean.TRUE, meta.get(SourceStatisticsSerializer.STATS_PARTIAL));
        assertEquals("file count still comes from the listing, not the gather", 3L, meta.get(SourceStatisticsSerializer.STATS_FILE_COUNT));
    }

    /**
     * Same dead fold, but the entries will be kept, so the gather reads every file: warming the per-file
     * rail is worth the reads on its own. Differs from
     * {@link #testStatsGatherStopsOnceTheFoldIsDeadAndNothingWillBeCached} in being cacheable at all; the
     * budget-only contrast is {@link #testStatsGatherStopsWhenTheSchemaBudgetRefusesTheFanOut}. A rule keyed
     * on the format would stop here and be wrong.
     */
    public void testStatsGatherStillFansOutWhenTheCacheWillKeepTheEntries() throws Exception {
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            AtomicInteger metadataReads = new AtomicInteger();
            StubStorageProvider provider = new StubStorageProvider(Map.of(PREFIX, threeFileListing()), threeFileSchemas());
            ThreeFileStats withoutRowCounts = new ThreeFileStats(threeFileSchemas(), Map.of());
            ExternalSourceResolver resolver = buildStatsResolver(provider, withoutRowCounts, metadataReads, cacheService);

            ExternalSourceResolution resolution = resolveFfw(resolver, Set.of(GLOB));
            assertNotNull(soleResolvedSource(resolution, GLOB));
            // Anchor read (1) plus the two non-anchor files; the anchor itself is served from the schema
            // cache inside the stats loop, as testFirstFileWinsEagerCacheableColdLoadsAllFiles pins. The
            // number that matters is that it is not 2: the gather did not stop.
            assertEquals("an admitted fan-out keeps reading: the entries it writes are the point", 3, metadataReads.get());
        }
    }

    /**
     * Cacheable, but the listing overruns the schema budget so admission refuses from the anchor estimate.
     * With the fold dead too there is nothing left to buy — the partitioned-tree case.
     */
    public void testStatsGatherStopsWhenTheSchemaBudgetRefusesTheFanOut() throws Exception {
        Settings tinyCache = Settings.builder()
            .put("esql.external.cache.size", "1kb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(tinyCache)) {
            AtomicInteger metadataReads = new AtomicInteger();
            StubStorageProvider provider = new StubStorageProvider(Map.of(PREFIX, threeFileListing()), threeFileSchemas());
            ThreeFileStats withoutRowCounts = new ThreeFileStats(threeFileSchemas(), Map.of());
            ExternalSourceResolver resolver = buildStatsResolver(provider, withoutRowCounts, metadataReads, cacheService);

            ExternalSourceResolution resolution = resolveFfw(resolver, Set.of(GLOB));
            assertNotNull(soleResolvedSource(resolution, GLOB));
            assertEquals("a refused fan-out pre-sizes from the anchor and stops at 1", 1, metadataReads.get());
        }
    }

    /**
     * A {@code null} {@code specsRequiringStats} keeps the original eager-for-every-spec behavior, so all footers
     * are read regardless of query shape.
     */
    public void testFirstFileWinsLegacyNullSetReadsAllFooters() throws Exception {
        AtomicInteger metadataReads = new AtomicInteger();
        ExternalSourceResolution resolution = resolveFfwWithRequirement(threeFileStats(), metadataReads, null, null);

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, GLOB);
        assertNotNull(resolved);
        assertEquals("legacy null set is eager for all paths", 4, metadataReads.get());
        Map<String, Object> meta = resolved.metadata().sourceMetadata();
        assertNull("legacy eager stats are complete", meta.get(SourceStatisticsSerializer.STATS_PARTIAL));
        assertEquals(6000L, meta.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
    }

    /**
     * Defer path (cacheable): only the anchor schema is loaded (1 cold load). The per-file stats
     * loop is skipped entirely.
     */
    public void testFirstFileWinsDeferCacheableLoadsAnchorOnly() throws Exception {
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            CountingStorageProvider provider = new CountingStorageProvider(Map.of(PREFIX, threeFileListing()), threeFileSchemas());
            ExternalSourceResolver resolver = buildStatsResolver(provider, threeFileStats(), null, cacheService);

            ExternalSourceResolution resolution = resolveFfw(resolver, Set.of());
            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, GLOB);
            assertNotNull(resolved);
            assertEquals("defer loads only the anchor schema", 1, provider.schemaCallCount.get());
            assertEquals(Boolean.TRUE, resolved.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL));
        }
    }

    /**
     * After an eager resolve warms the schema cache, a later defer resolve still stamps each file's
     * own footer types from that same cache entry. Without those types, alignment treats the pin as
     * the found type and a LONG file's cached harvest is served as if it were INTEGER.
     */
    public void testFirstFileWinsDeferWarmCacheKeepsPerFileInferredTypes() throws Exception {
        String anchorPath = "s3://bucket/data/a.parquet";
        String driftPath = "s3://bucket/data/b.parquet";
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        schemas.put(anchorPath, List.of(attr("x", DataType.INTEGER)));
        schemas.put(driftPath, List.of(attr("x", DataType.LONG)));
        ThreeFileStats stats = new ThreeFileStats(schemas, Map.of(anchorPath, 2L, driftPath, 2L));
        List<StorageEntry> listing = List.of(entry(anchorPath, 100), entry(driftPath, 200));

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            CountingStorageProvider provider = new CountingStorageProvider(Map.of(PREFIX, listing), schemas);
            ExternalSourceResolver resolver = buildStatsResolver(provider, stats, null, cacheService);

            resolveFfw(resolver, Set.of(GLOB));
            ExternalSourceResolution.ResolvedSource deferred = soleResolvedSource(resolveFfw(resolver, Set.of()), GLOB);
            assertNotNull(deferred);
            SchemaReconciliation.FileSchemaInfo driftInfo = deferred.schemaMap().get(StoragePath.of(driftPath));
            assertNotNull(driftInfo);
            assertEquals(Map.of("x", DataType.LONG), driftInfo.inferredTypes());
            assertEquals(Set.of("x"), ExternalSourceResolver.pinnedColumnsOf(driftInfo));
        }
    }

    /**
     * Cold defer has no per-file cache entry. The anchor's native schema is already known from the
     * footer that built the pin; other files keep a missing snapshot so split publication cannot
     * treat the pin as the found type.
     */
    public void testFirstFileWinsDeferLeavesNonAnchorNativeTypesUnknown() throws Exception {
        String anchorPath = "s3://bucket/data/a.parquet";
        String driftPath = "s3://bucket/data/b.parquet";
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        schemas.put(anchorPath, List.of(attr("x", DataType.INTEGER)));
        schemas.put(driftPath, List.of(attr("x", DataType.LONG)));
        ThreeFileStats stats = new ThreeFileStats(schemas, Map.of(anchorPath, 2L, driftPath, 2L));
        List<StorageEntry> listing = List.of(entry(anchorPath, 100), entry(driftPath, 200));

        CountingStorageProvider provider = new CountingStorageProvider(Map.of(PREFIX, listing), schemas);
        ExternalSourceResolver resolver = buildStatsResolver(provider, stats, null, null);

        ExternalSourceResolution.ResolvedSource deferred = soleResolvedSource(resolveFfw(resolver, Set.of()), GLOB);
        SchemaReconciliation.FileSchemaInfo anchorInfo = deferred.schemaMap().get(StoragePath.of(anchorPath));
        SchemaReconciliation.FileSchemaInfo driftInfo = deferred.schemaMap().get(StoragePath.of(driftPath));
        assertNotNull(anchorInfo);
        assertNotNull(driftInfo);
        assertEquals(Map.of("x", DataType.INTEGER), anchorInfo.inferredTypes());
        assertNull(driftInfo.inferredTypes());
        assertEquals(Set.of(), ExternalSourceResolver.pinnedColumnsOf(anchorInfo, true, DeclaredReadSpec.NONE));
        assertEquals(Set.of("x"), ExternalSourceResolver.pinnedColumnsOf(driftInfo, true, DeclaredReadSpec.NONE));
    }

    public void testFirstFileWinsOneFileGlobStampsAnchorNativeTypes() throws Exception {
        String anchorPath = "s3://bucket/data/a.parquet";
        Map<String, List<DatasetField>> schemas = Map.of(anchorPath, List.of(attr("x", DataType.INTEGER)));
        ThreeFileStats stats = new ThreeFileStats(schemas, Map.of(anchorPath, 2L));
        List<StorageEntry> listing = List.of(entry(anchorPath, 100));

        CountingStorageProvider provider = new CountingStorageProvider(Map.of(PREFIX, listing), schemas);
        ExternalSourceResolver resolver = buildStatsResolver(provider, stats, null, null);

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolveFfw(resolver, Set.of()), GLOB);
        SchemaReconciliation.FileSchemaInfo info = resolved.schemaMap().get(StoragePath.of(anchorPath));
        assertNotNull(info);
        assertEquals(Map.of("x", DataType.INTEGER), info.inferredTypes());
        assertEquals(Set.of(), ExternalSourceResolver.pinnedColumnsOf(info, true, DeclaredReadSpec.NONE));
    }

    public void testFirstFileWinsRepeatedAnchorPathKeepsNativeTypes() throws Exception {
        String anchorPath = "s3://bucket/data/a.parquet";
        Map<String, List<DatasetField>> schemas = Map.of(anchorPath, List.of(attr("x", DataType.INTEGER)));
        ThreeFileStats stats = new ThreeFileStats(schemas, Map.of(anchorPath, 2L));
        List<StorageEntry> listing = List.of(entry(anchorPath, 100), entry(anchorPath, 100));

        CountingStorageProvider provider = new CountingStorageProvider(Map.of(PREFIX, listing), schemas);
        ExternalSourceResolver resolver = buildStatsResolver(provider, stats, null, null);

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolveFfw(resolver, Set.of()), GLOB);
        SchemaReconciliation.FileSchemaInfo info = resolved.schemaMap().get(StoragePath.of(anchorPath));
        assertNotNull(info);
        assertEquals(Map.of("x", DataType.INTEGER), info.inferredTypes());
    }

    public void testAnchorPinnedFirstFileWinsRequiresMultiFileInferredRead() {
        Map<String, Object> ffw = configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS);
        Map<String, Object> ubn = configFor(FormatReader.SchemaResolution.UNION_BY_NAME);

        assertTrue(ExternalSourceResolver.isAnchorPinnedFirstFileWins(GLOB, ffw, DeclaredReadSpec.NONE));
        assertTrue(
            ExternalSourceResolver.isAnchorPinnedFirstFileWins(
                "s3://bucket/data/a.parquet,s3://bucket/data/b.parquet",
                ffw,
                DeclaredReadSpec.NONE
            )
        );
        assertFalse(ExternalSourceResolver.isAnchorPinnedFirstFileWins("s3://bucket/data/a.parquet", ffw, DeclaredReadSpec.NONE));
        assertFalse(ExternalSourceResolver.isAnchorPinnedFirstFileWins(null, ffw, DeclaredReadSpec.NONE));
        assertFalse(ExternalSourceResolver.isAnchorPinnedFirstFileWins(GLOB, ubn, DeclaredReadSpec.NONE));
        assertFalse(
            ExternalSourceResolver.isAnchorPinnedFirstFileWins(
                GLOB,
                ffw,
                DeclaredReadSpec.of(Map.of(), Map.of(), Set.of(), SchemaProvenance.DECLARED)
            )
        );
    }

    public void testNativeTypesUnknownRequiresAnchorPinAndMissingSnapshot() {
        ExternalSchema pin = new ExternalSchema(List.of(attr("x", DataType.INTEGER)));
        SchemaReconciliation.FileSchemaInfo unknown = new SchemaReconciliation.FileSchemaInfo(pin, null, null);
        assertTrue(ExternalSourceResolver.nativeTypesUnknown(unknown, true));
        assertTrue(ExternalSourceResolver.nativeTypesUnknown(null, true));
        assertFalse(ExternalSourceResolver.nativeTypesUnknown(unknown, false));
        assertFalse(ExternalSourceResolver.nativeTypesUnknown(null, false));
        assertFalse(
            ExternalSourceResolver.nativeTypesUnknown(
                new SchemaReconciliation.FileSchemaInfo(pin, null, null, Map.of("x", DataType.LONG)),
                true
            )
        );
    }

    public void testPinnedColumnsOfUnknownFirstFileWinsUsesPhysicalNamesAfterRename() {
        ExternalSchema overlaid = new ExternalSchema(List.of(attr("y", DataType.INTEGER)));
        SchemaReconciliation.FileSchemaInfo unknown = new SchemaReconciliation.FileSchemaInfo(overlaid, null, null);
        DeclaredReadSpec renamed = DeclaredReadSpec.of(Map.of("y", "x"), Map.of(), Set.of(), SchemaProvenance.INFERRED);
        assertEquals(Set.of("x"), ExternalSourceResolver.pinnedColumnsOf(unknown, true, renamed));
    }

    public void testPinnedColumnsOfKnownTypesUsesPhysicalNamesAfterRename() {
        ExternalSchema overlaid = new ExternalSchema(List.of(attr("y", DataType.INTEGER)));
        DeclaredReadSpec renamed = DeclaredReadSpec.of(Map.of("y", "x"), Map.of(), Set.of("y"));
        SchemaReconciliation.FileSchemaInfo pinned = new SchemaReconciliation.FileSchemaInfo(
            overlaid,
            null,
            null,
            Map.of("x", DataType.LONG)
        );
        SchemaReconciliation.FileSchemaInfo sameType = new SchemaReconciliation.FileSchemaInfo(
            overlaid,
            null,
            null,
            Map.of("x", DataType.INTEGER)
        );
        for (boolean anchorPinnedFirstFileWins : List.of(false, true)) {
            assertEquals(Set.of("x"), ExternalSourceResolver.pinnedColumnsOf(pinned, anchorPinnedFirstFileWins, renamed));
            assertEquals(Set.of(), ExternalSourceResolver.pinnedColumnsOf(sameType, anchorPinnedFirstFileWins, renamed));
        }
    }

    public void testNonStrictOverlayPreservesMissingFirstFileWinsNativeTypes() throws Exception {
        String anchorPath = "s3://bucket/data/a.parquet";
        String driftPath = "s3://bucket/data/b.parquet";
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        schemas.put(anchorPath, List.of(attr("x", DataType.INTEGER)));
        schemas.put(driftPath, List.of(attr("x", DataType.LONG)));
        ThreeFileStats stats = new ThreeFileStats(schemas, Map.of(anchorPath, 2L, driftPath, 2L));
        List<StorageEntry> listing = List.of(entry(anchorPath, 100), entry(driftPath, 200));

        CountingStorageProvider provider = new CountingStorageProvider(Map.of(PREFIX, listing), schemas);
        ExternalSourceResolver resolver = buildStatsResolver(provider, stats, null, null);
        DatasetMapping mapping = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.TRUE, Map.of("x", new DatasetFieldMapping("integer", null)))
        );

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(
            resolver,
            List.of(GLOB),
            Map.of(GLOB, new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS))),
            null,
            Map.of(GLOB, mapping),
            Set.of(),
            future
        );
        SchemaReconciliation.FileSchemaInfo driftInfo = soleResolvedSource(future.actionGet(), GLOB).schemaMap()
            .get(StoragePath.of(driftPath));
        assertNotNull(driftInfo);
        assertNull(driftInfo.inferredTypes());
    }

    /**
     * Under union_by_name a declared column one file stores under a type it cannot be read as (here integer for a
     * declared boolean, while the unified keyword is readable) is rejected at resolution under fail_fast, with the
     * message a data node reading that file reports. Under null_field or skip_row resolution leaves it to the readers,
     * which apply the policy to that file.
     */
    public void testNonStrictOverlayPerFileDriftFollowsErrorMode() throws Exception {
        String readablePath = "s3://bucket/data/a.parquet";
        String driftPath = "s3://bucket/data/b.parquet";
        for (String errorMode : List.of("fail_fast", "null_field", "skip_row")) {
            Map<String, List<DatasetField>> schemas = new HashMap<>();
            schemas.put(readablePath, List.of(attr("x", DataType.BOOLEAN)));
            schemas.put(driftPath, List.of(attr("x", DataType.INTEGER)));
            ThreeFileStats stats = new ThreeFileStats(schemas, Map.of(readablePath, 2L, driftPath, 2L));
            List<StorageEntry> listing = List.of(entry(readablePath, 100), entry(driftPath, 200));
            CountingStorageProvider provider = new CountingStorageProvider(Map.of(PREFIX, listing), schemas);
            ExternalSourceResolver resolver = buildStatsResolver(provider, stats, null, null);
            DatasetMapping mapping = new DatasetMapping(
                new DatasetMapping.Mappings(DatasetMapping.Dynamic.TRUE, Map.of("x", new DatasetFieldMapping("boolean", null)))
            );
            Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.UNION_BY_NAME));
            config.put("error_mode", errorMode);

            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(GLOB), Map.of(GLOB, config), null, Map.of(GLOB, mapping), Set.of(), future);
            if (errorMode.equals("fail_fast")) {
                IllegalArgumentException e = expectThrows(IllegalArgumentException.class, future::actionGet);
                assertEquals(
                    DeclaredTypeCoercions.uncoercibleColumnFailure("x", "b.parquet", DataType.INTEGER, DataType.BOOLEAN),
                    e.getMessage()
                );
            } else {
                ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(future.actionGet(), GLOB);
                assertEquals(DataType.BOOLEAN, resolved.metadata().schema().get(0).dataType());
            }
        }
    }

    /**
     * The same where the file has the declared column as unsupported, such as a map: the merged column is unsupported, and
     * the declared type is still read from the file that has it as a value.
     */
    public void testNonStrictOverlayUnsupportedInOneFileFollowsErrorMode() throws Exception {
        String readablePath = "s3://bucket/data/a.parquet";
        String unsupportedPath = "s3://bucket/data/b.parquet";
        for (String errorMode : List.of("fail_fast", "null_field", "skip_row")) {
            Map<String, List<DatasetField>> schemas = new HashMap<>();
            schemas.put(readablePath, List.of(attr("x", DataType.KEYWORD)));
            schemas.put(unsupportedPath, List.of(attr("x", DataType.UNSUPPORTED)));
            ThreeFileStats stats = new ThreeFileStats(schemas, Map.of(readablePath, 2L, unsupportedPath, 2L));
            List<StorageEntry> listing = List.of(entry(readablePath, 100), entry(unsupportedPath, 200));
            CountingStorageProvider provider = new CountingStorageProvider(Map.of(PREFIX, listing), schemas);
            ExternalSourceResolver resolver = buildStatsResolver(provider, stats, null, null);
            DatasetMapping mapping = new DatasetMapping(
                new DatasetMapping.Mappings(DatasetMapping.Dynamic.TRUE, Map.of("x", new DatasetFieldMapping("keyword", null)))
            );
            Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.UNION_BY_NAME));
            config.put("error_mode", errorMode);

            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(GLOB), Map.of(GLOB, config), null, Map.of(GLOB, mapping), Set.of(), future);
            if (errorMode.equals("fail_fast")) {
                IllegalArgumentException e = expectThrows(IllegalArgumentException.class, future::actionGet);
                assertEquals(
                    DeclaredTypeCoercions.uncoercibleColumnFailure("x", "b.parquet", DataType.UNSUPPORTED, DataType.KEYWORD),
                    e.getMessage()
                );
            } else {
                ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(future.actionGet(), GLOB);
                assertEquals(DataType.KEYWORD, resolved.metadata().schema().get(0).dataType());
                assertEquals(0, resolved.schemaMap().get(StoragePath.of(readablePath)).mapping().localIndex(0));
            }
        }
    }

    /** Files that disagree on one column change nothing for another: a declared type no value of it converts to is refused. */
    public void testNonStrictOverlayStillChecksTheColumnsTheFilesAgreeOn() throws Exception {
        String first = "s3://bucket/data/a.parquet";
        String second = "s3://bucket/data/b.parquet";
        Map<String, List<DatasetField>> schemas = Map.of(
            first,
            List.of(attr("x", DataType.LONG), attr("other", DataType.KEYWORD)),
            second,
            List.of(attr("x", DataType.LONG), attr("other", DataType.UNSUPPORTED))
        );
        ThreeFileStats stats = new ThreeFileStats(schemas, Map.of(first, 2L, second, 2L));
        List<StorageEntry> listing = List.of(entry(first, 100), entry(second, 200));
        CountingStorageProvider provider = new CountingStorageProvider(Map.of(PREFIX, listing), schemas);
        ExternalSourceResolver resolver = buildStatsResolver(provider, stats, null, null);
        DatasetMapping mapping = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.TRUE, Map.of("x", new DatasetFieldMapping("ip", null)))
        );
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.UNION_BY_NAME));
        config.put("error_mode", "null_field");

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(GLOB), Map.of(GLOB, config), null, Map.of(GLOB, mapping), Set.of(), future);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, future::actionGet);
        assertThat(e.getMessage(), containsString("declared type [ip] for column [x] cannot be read from the file's type [long]"));
    }

    /** Resolver asks the format reader, so Parquet admits declared long->ip while ORC continues to reject it. */
    public void testParquetSupportsDeclaredLongToIpWhileOrcRejects() throws Exception {
        String parquetFile = "s3://bucket/data/a.parquet";
        String orcFile = "s3://bucket/data/a.orc";
        Map<String, List<DatasetField>> schemas = Map.of(
            parquetFile,
            List.of(attr("ip", DataType.LONG)),
            orcFile,
            List.of(attr("ip", DataType.LONG))
        );
        Map<String, Long> rowCounts = Map.of(parquetFile, 2L, orcFile, 2L);
        CountingStorageProvider provider = new CountingStorageProvider(
            Map.of(parquetFile, List.of(entry(parquetFile, 100)), orcFile, List.of(entry(orcFile, 100))),
            schemas
        );
        StubFormatReaderWithStats parquetReader = new StubFormatReaderWithStats(schemas, rowCounts) {
            @Override
            public boolean supportsDeclaredCoercion(DataType from, DataType to) {
                return (from == DataType.LONG && to == DataType.IP) || super.supportsDeclaredCoercion(from, to);
            }
        };
        StubFormatReaderWithStats orcReader = new StubFormatReaderWithStats(schemas, rowCounts) {
            @Override
            public String formatName() {
                return "orc";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".orc");
            }
        };
        ExternalSourceResolver resolver = buildResolver(
            provider,
            Set.of(FormatSpec.of("parquet", ".parquet"), FormatSpec.of("orc", ".orc")),
            Map.of("parquet", (s, bf) -> parquetReader, "orc", (s, bf) -> orcReader),
            null,
            Settings.EMPTY
        );
        DatasetMapping mapping = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.TRUE, Map.of("ip", new DatasetFieldMapping("ip", null)))
        );

        PlainActionFuture<ExternalSourceResolution> parquetFuture = new PlainActionFuture<>();
        resolvePaths(
            resolver,
            List.of(parquetFile),
            Map.of(parquetFile, Map.of("format", "parquet")),
            null,
            Map.of(parquetFile, mapping),
            Set.of(),
            parquetFuture
        );
        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(parquetFuture.actionGet(), parquetFile);
        assertEquals(DataType.IP, resolved.metadata().schema().get(0).dataType());

        PlainActionFuture<ExternalSourceResolution> orcFuture = new PlainActionFuture<>();
        resolvePaths(
            resolver,
            List.of(orcFile),
            Map.of(orcFile, Map.of("format", "orc")),
            null,
            Map.of(orcFile, mapping),
            Set.of(),
            orcFuture
        );
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, orcFuture::actionGet);
        assertThat(e.getMessage(), containsString("declared type [ip] for column [ip] cannot be read from the file's type [long] — [orc]"));
    }

    /** Multi-file FIRST_FILE_WINS threads the format predicate so Parquet LONG->IP does not rewrite file stats to all-null. */
    public void testFirstFileWinsMultiFileStatsRespectsFormatCoercionPredicate() throws Exception {
        String firstFile = PREFIX + "a.parquet";
        String secondFile = PREFIX + "b.parquet";
        Map<String, List<DatasetField>> schemas = Map.of(
            firstFile,
            List.of(attr("ip", DataType.IP)),
            secondFile,
            List.of(attr("ip", DataType.LONG))
        );
        Map<String, Long> rowCounts = Map.of(firstFile, 2L, secondFile, 3L);
        CountingStorageProvider provider = new CountingStorageProvider(
            Map.of(PREFIX, List.of(entry(firstFile, 100), entry(secondFile, 100))),
            schemas
        );
        StubFormatReaderWithStats parquetReader = new StubFormatReaderWithStats(schemas, rowCounts) {
            @Override
            public boolean supportsDeclaredCoercion(DataType from, DataType to) {
                return (from == DataType.LONG && to == DataType.IP) || super.supportsDeclaredCoercion(from, to);
            }

            @Override
            Optional<Map<String, SourceStatistics.ColumnStatistics>> columnsFor(String path) {
                long rows = rowCounts.get(path);
                return Optional.of(Map.of("ip", new SourceStatistics.ColumnStatistics() {
                    @Override
                    public OptionalLong nullCount() {
                        return OptionalLong.of(0L);
                    }

                    @Override
                    public OptionalLong valueCount() {
                        return OptionalLong.of(rows);
                    }

                    @Override
                    public OptionalLong distinctCount() {
                        return OptionalLong.empty();
                    }

                    @Override
                    public Optional<Object> minValue() {
                        return Optional.empty();
                    }

                    @Override
                    public Optional<Object> maxValue() {
                        return Optional.empty();
                    }
                }));
            }
        };
        ExternalSourceResolver resolver = buildResolver(
            provider,
            Set.of(FormatSpec.of("parquet", ".parquet")),
            Map.of("parquet", (s, bf) -> parquetReader),
            null,
            Settings.EMPTY
        );
        DatasetMapping mapping = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.TRUE, Map.of("ip", new DatasetFieldMapping("ip", null)))
        );

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(
            resolver,
            List.of(GLOB),
            Map.of(GLOB, configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS)),
            null,
            Map.of(GLOB, mapping),
            Set.of(GLOB),
            future
        );
        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(future.actionGet(), GLOB);
        Map<String, Object> stats = resolved.metadata().sourceMetadata();
        assertEquals(5L, ((Number) stats.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
        // File 1 has an IP anchor (2 non-null values); file 2 (LONG -> IP) is admitted by Parquet's format
        // predicate so its counts are dropped as unknown rather than rewritten to all-null (value_count=2, null_count=3).
        assertNull(stats.get(SourceStatisticsSerializer.columnValueCountKey("ip")));
        assertNull(stats.get(SourceStatisticsSerializer.columnNullCountKey("ip")));
    }

    /** A declared column that is unsupported in every file is refused whatever the error mode: no file can be read as declared. */
    public void testNonStrictOverlayUnsupportedInEveryFileIsRefused() throws Exception {
        Map<String, List<DatasetField>> schemas = Map.of(
            "s3://bucket/data/a.parquet",
            List.of(attr("x", DataType.UNSUPPORTED)),
            "s3://bucket/data/b.parquet",
            List.of(attr("x", DataType.UNSUPPORTED))
        );
        ThreeFileStats stats = new ThreeFileStats(schemas, Map.of("s3://bucket/data/a.parquet", 2L, "s3://bucket/data/b.parquet", 2L));
        List<StorageEntry> listing = List.of(entry("s3://bucket/data/a.parquet", 100), entry("s3://bucket/data/b.parquet", 200));
        CountingStorageProvider provider = new CountingStorageProvider(Map.of(PREFIX, listing), schemas);
        ExternalSourceResolver resolver = buildStatsResolver(provider, stats, null, null);
        DatasetMapping mapping = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.TRUE, Map.of("x", new DatasetFieldMapping("keyword", null)))
        );
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.UNION_BY_NAME));
        config.put("error_mode", "null_field");

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(GLOB), Map.of(GLOB, config), null, Map.of(GLOB, mapping), Set.of(), future);
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, future::actionGet);
        assertThat(e.getMessage(), containsString("cannot be read from the file's type [unsupported]"));
    }

    /**
     * Under first_file_wins a later file whose declared column drifts to an uncoercible type is left to the readers
     * even under fail_fast, also when the eager stats gather has recorded that file's own types: a plan-time check on
     * them would fail a query only for the shapes (or cache states) that gather, whether or not it reads the column.
     */
    public void testFirstFileWinsDriftOfDeclaredColumnIsLeftToTheReaders() throws Exception {
        String anchorPath = "s3://bucket/data/a.parquet";
        String driftPath = "s3://bucket/data/b.parquet";
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        schemas.put(anchorPath, List.of(attr("x", DataType.BOOLEAN)));
        schemas.put(driftPath, List.of(attr("x", DataType.INTEGER)));
        ThreeFileStats stats = new ThreeFileStats(schemas, Map.of(anchorPath, 2L, driftPath, 2L));
        List<StorageEntry> listing = List.of(entry(anchorPath, 100), entry(driftPath, 200));
        CountingStorageProvider provider = new CountingStorageProvider(Map.of(PREFIX, listing), schemas);
        ExternalSourceResolver resolver = buildStatsResolver(provider, stats, null, null);
        DatasetMapping mapping = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.TRUE, Map.of("x", new DatasetFieldMapping("boolean", null)))
        );
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        config.put("error_mode", "fail_fast");

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(GLOB), Map.of(GLOB, config), null, Map.of(GLOB, mapping), Set.of(GLOB), future);
        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(future.actionGet(), GLOB);

        assertEquals(DataType.BOOLEAN, resolved.metadata().schema().get(0).dataType());
        SchemaReconciliation.FileSchemaInfo driftInfo = resolved.schemaMap().get(StoragePath.of(driftPath));
        assertEquals("the eager gather recorded the drifted file's own type", Map.of("x", DataType.INTEGER), driftInfo.inferredTypes());
    }

    public void testPartitionedNonStrictRenamePreservesMissingFirstFileWinsNativeTypes() throws Exception {
        String glob = PREFIX + "year=*/month=*/*.parquet";
        String anchorPath = PREFIX + "year=2024/month=01/a.parquet";
        String driftPath = PREFIX + "year=2024/month=01/b.parquet";
        Map<String, List<DatasetField>> schemas = Map.of(
            anchorPath,
            List.of(attr("year", DataType.KEYWORD), attr("x", DataType.INTEGER)),
            driftPath,
            List.of(attr("year", DataType.KEYWORD), attr("x", DataType.LONG))
        );
        ThreeFileStats stats = new ThreeFileStats(schemas, Map.of(anchorPath, 2L, driftPath, 2L));
        List<StorageEntry> listing = List.of(entry(anchorPath, 100), entry(driftPath, 200));
        CountingStorageProvider provider = new CountingStorageProvider(Map.of(PREFIX, listing), schemas);
        AtomicInteger metadataReads = new AtomicInteger();
        ExternalSourceResolver resolver = buildStatsResolver(provider, stats, metadataReads, null);
        DatasetMapping mapping = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.TRUE, Map.of("y", new DatasetFieldMapping("integer", "x")))
        );
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        config.put("partition_detection", "hive");

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(glob), Map.of(glob, config), null, Map.of(glob, mapping), Set.of(), future);
        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(future.actionGet(), glob);
        SchemaReconciliation.FileSchemaInfo anchorInfo = resolved.schemaMap().get(StoragePath.of(anchorPath));
        SchemaReconciliation.FileSchemaInfo driftInfo = resolved.schemaMap().get(StoragePath.of(driftPath));

        assertEquals(1, metadataReads.get());
        assertEquals(Map.of("year", DataType.KEYWORD, "x", DataType.INTEGER), anchorInfo.inferredTypes());
        assertNull(driftInfo.inferredTypes());
        assertEquals(Map.of("y", "x"), resolved.declaredReadSpec().renames());
        assertEquals(Set.of("year", "month"), resolved.fileList().partitionMetadata().partitionColumns().keySet());
        assertEquals(Set.of("year", "y"), driftInfo.fileSchema().names());
        assertEquals(1, driftInfo.mapping().width());
        assertEquals(1, driftInfo.mapping().localIndex(0));
        assertEquals(Set.of(), ExternalSourceResolver.pinnedColumnsOf(anchorInfo, true, resolved.declaredReadSpec()));
        assertEquals(Set.of("year", "x"), ExternalSourceResolver.pinnedColumnsOf(driftInfo, true, resolved.declaredReadSpec()));
    }

    /**
     * Eager path (cacheable, cold): the anchor schema plus every other file is loaded once
     * (N cold loads, anchor reused from cache in the stats loop). Aggregated stats are complete.
     */
    public void testFirstFileWinsEagerCacheableColdLoadsAllFiles() throws Exception {
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            CountingStorageProvider provider = new CountingStorageProvider(Map.of(PREFIX, threeFileListing()), threeFileSchemas());
            ExternalSourceResolver resolver = buildStatsResolver(provider, threeFileStats(), null, cacheService);

            ExternalSourceResolution resolution = resolveFfw(resolver, Set.of(GLOB));
            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, GLOB);
            assertNotNull(resolved);
            assertEquals("eager cold-loads all 3 file schemas exactly once", 3, provider.schemaCallCount.get());
            Map<String, Object> meta = resolved.metadata().sourceMetadata();
            assertNull(meta.get(SourceStatisticsSerializer.STATS_PARTIAL));
            assertEquals(6000L, meta.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    /**
     * Anchor-stats invariant: deferred metadata is {@code STATS_PARTIAL == true} and
     * {@link SplitStats#resolveEffectiveStats} over empty splits returns {@code null} — proving the
     * anchor-only stats are never consumed as global stats downstream.
     */
    public void testDeferredMetadataNeverConsumedAsGlobalStats() throws Exception {
        AtomicInteger metadataReads = new AtomicInteger();
        ExternalSourceResolution resolution = resolveFfwWithRequirement(threeFileStats(), metadataReads, Set.of(), null);

        Map<String, Object> meta = soleResolvedSource(resolution, GLOB).metadata().sourceMetadata();
        assertEquals(Boolean.TRUE, meta.get(SourceStatisticsSerializer.STATS_PARTIAL));
        assertNull(
            "deferred (partial) anchor stats must not resolve as global split stats",
            SplitStats.resolveEffectiveStats(List.of(), meta)
        );
    }

    /**
     * Regression: the UNION_BY_NAME / STRICT reconciliation path must read every file regardless of
     * {@code pathsRequiringStats} — it needs all schemas to build the unified schema and cannot
     * defer. An empty (defer-everything) set must not change its behavior.
     */
    public void testReconciliationPathReadsAllFilesRegardlessOfStatsRequirement() throws Exception {
        for (FormatReader.SchemaResolution strategy : List.of(
            FormatReader.SchemaResolution.UNION_BY_NAME,
            FormatReader.SchemaResolution.STRICT
        )) {
            AtomicInteger metadataReads = new AtomicInteger();
            // empty pathsRequiringStats would defer under FFW; the reconciliation path ignores it.
            ExternalSourceResolution resolution = resolveFfwWithRequirement(threeFileStats(), metadataReads, Set.of(), strategy);

            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, GLOB);
            assertNotNull("[" + strategy + "] resolved source must not be null", resolved);
            assertEquals("[" + strategy + "] reconciliation must read all files", 3, metadataReads.get());
            Map<String, Object> meta = resolved.metadata().sourceMetadata();
            assertNull("[" + strategy + "] reconciliation stats are complete", meta.get(SourceStatisticsSerializer.STATS_PARTIAL));
            assertEquals("[" + strategy + "] aggregated row count", 6000L, meta.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    // ----- helpers for the requiresStats tests -----

    private static final String GLOB = "s3://bucket/data/*.parquet";
    private static final String PREFIX = "s3://bucket/data/";

    private static Map<String, List<DatasetField>> threeFileSchemas() {
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/a.parquet", schema);
        schemasByPath.put("s3://bucket/data/b.parquet", schema);
        schemasByPath.put("s3://bucket/data/c.parquet", schema);
        return schemasByPath;
    }

    private static Map<String, Long> threeFileRowCounts() {
        Map<String, Long> rowCounts = new HashMap<>();
        rowCounts.put("s3://bucket/data/a.parquet", 1000L);
        rowCounts.put("s3://bucket/data/b.parquet", 2000L);
        rowCounts.put("s3://bucket/data/c.parquet", 3000L);
        return rowCounts;
    }

    private record ThreeFileStats(Map<String, List<DatasetField>> schemas, Map<String, Long> rowCounts) {}

    private static ThreeFileStats threeFileStats() {
        return new ThreeFileStats(threeFileSchemas(), threeFileRowCounts());
    }

    private static List<StorageEntry> threeFileListing() {
        return List.of(
            entry("s3://bucket/data/a.parquet", 100),
            entry("s3://bucket/data/b.parquet", 200),
            entry("s3://bucket/data/c.parquet", 300)
        );
    }

    private static Settings cacheEnabledSettings() {
        return Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();
    }

    /**
     * Non-cacheable FFW resolve that counts footer reads (format-reader metadata calls) and threads a
     * {@code specsRequiringStats} set through {@link #resolvePaths}, which lifts paths to specs for the one
     * {@code resolve}.
     */
    private ExternalSourceResolution resolveFfwWithRequirement(
        ThreeFileStats stats,
        AtomicInteger metadataReadCounter,
        Set<String> pathsRequiringStats,
        FormatReader.SchemaResolution strategy
    ) throws Exception {
        StubStorageProvider storageProvider = new StubStorageProvider(Map.of(PREFIX, threeFileListing()), stats.schemas());
        ExternalSourceResolver resolver = buildStatsResolver(storageProvider, stats, metadataReadCounter, null);
        Map<String, Object> config = configFor(strategy == null ? FormatReader.SchemaResolution.FIRST_FILE_WINS : strategy);
        return resolveFfwWithConfig(resolver, pathsRequiringStats, config);
    }

    /**
     * A dataset's partition columns are derived from the paths its schema's listing saw, so they are the dataset's
     * answer and not the query's. Before the two listings were separated, a query reading rows folded over every
     * path while one reading none folded over a sample, and a value late in listing order could widen a column's
     * type for the first and not the second - the same dataset reporting a column differently depending on the
     * limit it was asked for.
     */
    public void testPartitionColumnsAreTheSameWhateverTheQueryAsksFor() throws Exception {
        String glob = PREFIX + "year=*/*.parquet";
        List<StorageEntry> listing = List.of(
            entry(PREFIX + "year=2024/a.parquet", 100),
            entry(PREFIX + "year=2024/b.parquet", 100),
            // Past the sample, and it would widen year from a number to a keyword for anyone who folded this far.
            entry(PREFIX + "year=unknown/c.parquet", 100)
        );
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        for (StorageEntry e : listing) {
            schemas.put(e.path().toString(), List.of(attr("x", DataType.INTEGER)));
        }
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        config.put("partition_detection", "hive");
        config.put(PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE, 2);

        Map<String, DataType> readingNoRows = partitionColumnsOf(schemas, listing, glob, config, Set.of(glob));
        Map<String, DataType> readingRows = partitionColumnsOf(schemas, listing, glob, config, Set.of());

        assertEquals("the partition columns are the dataset's, not the query's", readingNoRows, readingRows);
        assertEquals("and they are typed from the paths the mode's listing saw", Map.of("year", DataType.INTEGER), readingRows);
    }

    /**
     * With {@code external_paged_reducers} enabled, ungrouped {@code STATS} ({@code EAGER_STATS}) over a
     * Hive dataset lists fully so planning-time folds and warm dataset aggregates stay complete, while
     * keeping the sample-inferred partition column set and types so it agrees with row queries.
     */
    public void testPartitionColumnsAreTheSameForPagedStatsAndRows() throws Exception {
        String glob = PREFIX + "year=*/*.parquet";
        List<StorageEntry> listing = List.of(
            entry(PREFIX + "year=2024/a.parquet", 100),
            entry(PREFIX + "year=2024/b.parquet", 100),
            entry(PREFIX + "year=unknown/c.parquet", 100)
        );
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        for (StorageEntry e : listing) {
            schemas.put(e.path().toString(), List.of(attr("x", DataType.INTEGER)));
        }
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        config.put("partition_detection", "hive");
        config.put(PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE, 2);

        ExternalSourceResolver resolver = createResolver(schemas, Map.of(PREFIX, listing));
        ExternalSourceSpec spec = new ExternalSourceSpec(glob, config);

        PlainActionFuture<ExternalSourceResolution> rowsFut = new PlainActionFuture<>();
        resolver.resolve(List.of(spec), null, null, Set.of(), Set.of(), null, true, rowsFut);
        ExternalSourceResolution.ResolvedSource rowsSrc = soleResolvedSource(rowsFut.actionGet(), glob);
        assertTrue(rowsSrc.fileList().isTruncated());
        assertEquals(2, rowsSrc.fileList().fileCount());
        assertEquals(Map.of("year", DataType.INTEGER), rowsSrc.fileList().partitionMetadata().partitionColumns());

        // EAGER_STATS lists fully on Hive while preserving the sample-inferred partition schema.
        PlainActionFuture<ExternalSourceResolution> statsFut = new PlainActionFuture<>();
        resolver.resolve(List.of(spec), null, null, Set.of(spec), Set.of(), null, true, statsFut);
        ExternalSourceResolution.ResolvedSource statsSrc = soleResolvedSource(statsFut.actionGet(), glob);
        assertFalse(statsSrc.fileList().isTruncated());
        assertEquals(3, statsSrc.fileList().fileCount());
        assertEquals(Map.of("year", DataType.INTEGER), statsSrc.fileList().partitionMetadata().partitionColumns());
        assertEquals(2024, statsSrc.fileList().partitionMetadata().valuesAsMap(0).get("year"));
        assertNull(statsSrc.fileList().partitionMetadata().valuesAsMap(2).get("year"));
    }

    private Map<String, DataType> partitionColumnsOf(
        Map<String, List<DatasetField>> schemas,
        List<StorageEntry> listing,
        String glob,
        Map<String, Object> config,
        Set<String> pathsReadingNoRows
    ) {
        ExternalSourceResolver resolver = createResolver(schemas, Map.of(PREFIX, listing));
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>(config)), null, null, Set.of(), pathsReadingNoRows, future);
        return soleResolvedSource(future.actionGet(), glob).fileList().partitionMetadata().partitionColumns();
    }

    public void testTheSchemasListingCostsTheSameWhateverTheQueryAsksFor() throws Exception {
        int wide = 2500;
        List<StorageEntry> listing = new ArrayList<>();
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        Map<String, Long> rowCounts = new HashMap<>();
        for (int i = 0; i < wide; i++) {
            String path = String.format(Locale.ROOT, "s3://bucket/data/part-%06d.parquet", i);
            listing.add(entry(path, 100));
            schemas.put(path, List.of(attr("x", DataType.INTEGER)));
            rowCounts.put(path, 1L);
        }
        ThreeFileStats stats = new ThreeFileStats(schemas, rowCounts);

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            CountingStorageProvider provider = new CountingStorageProvider(Map.of(PREFIX, listing), schemas);
            ExternalSourceResolver resolver = buildStatsResolver(provider, stats, null, cacheService);

            ExternalSourceResolution discovery = resolveWithNoRowPaths(resolver, Set.of(GLOB));
            // Each resolve gets its own provider and resolver, so the second is as cold as the first: a warm schema
            // cache would otherwise make the reading query look cheaper than it is.
            ExternalSourceResolution.ResolvedSource bounded = soleResolvedSource(discovery, GLOB);
            assertNotNull(bounded);
            assertEquals("schema discovery stops at the key bound", 1000, bounded.fileList().fileCount());
            assertTrue("and says that it did", bounded.fileList().isTruncated());
            int listsForNoRows = provider.listCallCount.get();
            int opensForNoRows = provider.schemaCallCount.get();

            CountingStorageProvider readingProvider = new CountingStorageProvider(Map.of(PREFIX, listing), schemas);
            ExternalSourceResolution.ResolvedSource full;
            try (ExternalSourceCacheService readingCache = new ExternalSourceCacheService(cacheEnabledSettings())) {
                ExternalSourceResolver readingResolver = buildStatsResolver(readingProvider, stats, null, readingCache);
                full = soleResolvedSource(resolveWithNoRowPaths(readingResolver, Set.of()), GLOB);
            }
            assertNotNull(full);

            // The mode says one file defines the schema, so answering it costs the same whatever the query asked
            // for. What a query that reads rows needs beyond that is split discovery's to find, and the end-to-end
            // guarantee that it does find it is ExternalSchemaDiscoveryBoundIT's.
            assertEquals("the schema's listing is the mode's, not the query's", 1000, full.fileList().fileCount());
            assertTrue(full.fileList().isTruncated());
            assertEquals("and lists no more for a reading query", listsForNoRows, readingProvider.listCallCount.get());
            assertEquals("and opens no more files for it", opensForNoRows, readingProvider.schemaCallCount.get());
            assertEquals("one file defines the schema under first_file_wins", 1, opensForNoRows);

            // And the bounded listing is shared with the next query that asks the same question. The hazard this
            // guards - a prefix served to a query that wanted the dataset, which would read a fraction of it and
            // report success - is held by the key rather than by refusing the cache: the extent is part of the
            // address, so only a query asking for the same bound can be served this entry. Asking for the same
            // bound is asking the same question, and the answer is the same listing.
            ExternalSourceResolution.ResolvedSource second = soleResolvedSource(resolveWithNoRowPaths(resolver, Set.of(GLOB)), GLOB);
            assertNotNull(second);
            assertEquals(
                "a second resolve asking for the same bound is served the cached prefix",
                listsForNoRows,
                provider.listCallCount.get()
            );
            // Identity, not equality, and this is the assertion the incident is about. What killed a 1 GiB search
            // node was not the cost of listing twice - it was holding the listing twice: every concurrent query
            // kept its own 1,000-entry copy, charged to the request breaker until the query closed, and a few
            // hundred of those is the whole heap. Two resolutions reaching the same object is what makes the
            // resident cost one listing instead of one per query, and equality would pass while each query still
            // held a copy of its own.
            assertSame("and holds the same listing, not a copy of it", bounded.fileList(), second.fileList());
        }
    }

    /** As above, but for the resolution modes whose schema is defined over every file: those are never bounded. */
    public void testUnionByNameAndStrictAreNeverBoundedEvenWhenNoRowsAreRead() throws Exception {
        int wide = 1200;
        List<StorageEntry> listing = new ArrayList<>();
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        Map<String, Long> rowCounts = new HashMap<>();
        for (int i = 0; i < wide; i++) {
            String path = String.format(Locale.ROOT, "s3://bucket/data/part-%06d.parquet", i);
            listing.add(entry(path, 100));
            schemas.put(path, List.of(attr("x", DataType.INTEGER)));
            rowCounts.put(path, 1L);
        }
        ThreeFileStats stats = new ThreeFileStats(schemas, rowCounts);

        for (FormatReader.SchemaResolution mode : List.of(
            FormatReader.SchemaResolution.UNION_BY_NAME,
            FormatReader.SchemaResolution.STRICT
        )) {
            StubStorageProvider provider = new StubStorageProvider(Map.of(PREFIX, listing), schemas);
            ExternalSourceResolver resolver = buildStatsResolver(provider, stats, null, null);
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(GLOB), Map.of(GLOB, new HashMap<>(configFor(mode))), null, null, Set.of(), Set.of(GLOB), future);
            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(future.actionGet(), GLOB);
            assertNotNull(resolved);
            assertEquals(
                mode + " reconciles every file by contract, so a prefix would answer a narrower schema",
                wide,
                resolved.fileList().fileCount()
            );
            assertFalse(mode + " must not be truncated", resolved.fileList().isTruncated());
        }
    }

    /**
     * The bound and the cache-bypass are one decision, so they must be taken together. A dataset whose file order
     * is not listing order cannot be answered from a prefix, and deciding that only after bypassing the cache
     * would produce a full listing that is neither read from nor written to it — slower than not bounding, and it
     * leaves the cache cold for the query that follows. Here the second resolve must serve from the cache, which
     * it can only do if the first wrote to it.
     */
    public void testNonDefaultFileOrderKeepsUsingTheListingCache() throws Exception {
        List<StorageEntry> listing = new ArrayList<>();
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        Map<String, Long> rowCounts = new HashMap<>();
        for (int i = 0; i < 1500; i++) {
            String path = String.format(Locale.ROOT, "s3://bucket/data/part-%06d.parquet", i);
            listing.add(entry(path, 100));
            schemas.put(path, List.of(attr("x", DataType.INTEGER)));
            rowCounts.put(path, 1L);
        }
        ThreeFileStats stats = new ThreeFileStats(schemas, rowCounts);
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        config.put("file_sort_by", "name");
        config.put("file_order", "desc");

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            CountingStorageProvider provider = new CountingStorageProvider(Map.of(PREFIX, listing), schemas);
            ExternalSourceResolver resolver = buildStatsResolver(provider, stats, null, cacheService);

            ExternalSourceResolution.ResolvedSource first = soleResolvedSource(resolveForSchemaDiscovery(resolver, config), GLOB);
            assertNotNull(first);
            assertFalse("a dataset ordering the glob itself cannot be answered from a prefix", first.fileList().isTruncated());
            assertEquals(1500, first.fileList().fileCount());
            int listsAfterFirst = provider.listCallCount.get();

            ExternalSourceResolution.ResolvedSource second = soleResolvedSource(resolveForSchemaDiscovery(resolver, config), GLOB);
            assertNotNull(second);
            assertEquals(1500, second.fileList().fileCount());
            assertEquals("the second resolve must be served from the listing cache", listsAfterFirst, provider.listCallCount.get());
        }
    }

    /**
     * The bound must come from the dataset's {@code partition_sample_size}, not from any integer that happens to
     * share its default. Set it to a value no default could be mistaken for.
     */
    public void testBoundComesFromThePartitionSampleSizeSetting() throws Exception {
        int configured = 37;
        List<StorageEntry> listing = new ArrayList<>();
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        Map<String, Long> rowCounts = new HashMap<>();
        for (int i = 0; i < 500; i++) {
            String path = String.format(Locale.ROOT, "s3://bucket/data/part-%06d.parquet", i);
            listing.add(entry(path, 100));
            schemas.put(path, List.of(attr("x", DataType.INTEGER)));
            rowCounts.put(path, 1L);
        }
        ThreeFileStats stats = new ThreeFileStats(schemas, rowCounts);
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        config.put(PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE, configured);

        StubStorageProvider provider = new StubStorageProvider(Map.of(PREFIX, listing), schemas);
        ExternalSourceResolver resolver = buildStatsResolver(provider, stats, null, null);

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolveForSchemaDiscovery(resolver, config), GLOB);
        assertNotNull(resolved);
        assertEquals("the bound is whatever the dataset says", configured, resolved.fileList().fileCount());
        assertTrue(resolved.fileList().isTruncated());
    }

    /**
     * Which modes may be answered from a prefix, asserted on the predicate itself.
     * <p>
     * No query can separate this guard from the file-order guard beside it: {@code FileOrderConfig.forListing} is
     * {@code firstFileWins(config) ? fromConfig(config) : NAME_ASC}, reading the same resolution, so it already
     * refuses every mode this one refuses. Removing this guard changes no observable answer today - which is
     * exactly why it needs pinning here, before a later change to file ordering makes it the only one left.
     */
    public void testOnlyAModeWhoseSchemaOneFileAnswersMayBeBounded() {
        assertTrue("a declared mapping needs no file at all", ExternalSourceResolver.schemaAnswerableFromAPrefix(null));
        assertTrue(
            "first_file_wins needs exactly one",
            ExternalSourceResolver.schemaAnswerableFromAPrefix(FormatReader.SchemaResolution.FIRST_FILE_WINS)
        );
        assertFalse(
            "union_by_name folds every file by contract",
            ExternalSourceResolver.schemaAnswerableFromAPrefix(FormatReader.SchemaResolution.UNION_BY_NAME)
        );
        for (FormatReader.SchemaResolution mode : FormatReader.SchemaResolution.values()) {
            if (mode != FormatReader.SchemaResolution.FIRST_FILE_WINS) {
                assertFalse(
                    "a mode nobody has classified must decline the bound, not be granted it: " + mode,
                    ExternalSourceResolver.schemaAnswerableFromAPrefix(mode)
                );
            }
        }
    }

    /**
     * A {@code _file.*} filter decides which files the query reads, so it also decides which file
     * {@code first_file_wins} pins the schema to — the first of the files that remain.
     */
    public void testAFileMetadataHintNarrowsTheFfwListingAndItsSchemaAnchor() throws Exception {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/a.parquet", 100),
            entry("s3://bucket/data/b.parquet", 200),
            entry("s3://bucket/data/c.parquet", 300)
        );
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        schemas.put("s3://bucket/data/a.parquet", List.of(attr("from_a", DataType.INTEGER)));
        schemas.put("s3://bucket/data/b.parquet", List.of(attr("from_b", DataType.INTEGER)));
        schemas.put("s3://bucket/data/c.parquet", List.of(attr("from_c", DataType.INTEGER)));
        var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
            FileMetadataColumns.NAME,
            PartitionFilterHintExtractor.Operator.EQUALS,
            List.of("c.parquet")
        );
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        // Large enough to hold all three files. At one key the listing stops before c.parquet exists to be
        // chosen, so the anchor is a.parquet whether the hint was withheld or not and the test proves nothing.
        config.put(PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE, 3);

        ExternalSourceResolver resolver = createResolver(schemas, Map.of("s3://bucket/data/", listing));
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(GLOB), Map.of(GLOB, config), Map.of(GLOB, List.of(hint)), null, Set.of(), Set.of(GLOB), future);
        ExternalSourceResolution resolved = future.actionGet();

        ExternalSourceResolution.ResolvedSource source = soleResolvedSource(resolved, GLOB);
        assertEquals(1, source.fileList().fileCount());
        assertEquals("s3://bucket/data/c.parquet", source.fileList().path(0).toString());
        assertEquals(
            "FFW schema follows the files the query reads",
            List.of("from_c"),
            source.metadata().schema().stream().map(DatasetField::name).toList()
        );
    }

    /**
     * A partition hint narrows the listing even under {@code first_file_wins}: the files the query
     * reads are the ones discovery must charge, and the schema pin is the first of those files.
     */
    public void testAPartitionHintNarrowsTheFfwListingAndItsSchemaAnchor() throws Exception {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/year=2024/a.parquet", 100),
            entry("s3://bucket/data/year=2025/b.parquet", 200)
        );
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        schemas.put("s3://bucket/data/year=2024/a.parquet", List.of(attr("from_2024", DataType.INTEGER)));
        schemas.put("s3://bucket/data/year=2025/b.parquet", List.of(attr("from_2025", DataType.INTEGER)));
        var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
            "year",
            PartitionFilterHintExtractor.Operator.EQUALS,
            List.of(2025)
        );
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        config.put(PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE, 1);

        String glob = PREFIX + "year=*/*.parquet";
        ExternalSourceResolver resolver = createResolver(
            schemas,
            Map.of(PREFIX, listing, "s3://bucket/data/year=2025/", List.of(entry("s3://bucket/data/year=2025/b.parquet", 200)))
        );
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(glob), Map.of(glob, config), Map.of(glob, List.of(hint)), null, Set.of(), Set.of(glob), future);

        ExternalSourceResolution.ResolvedSource source = soleResolvedSource(future.actionGet(), glob);
        assertEquals(1, source.fileList().fileCount());
        assertEquals("s3://bucket/data/year=2025/b.parquet", source.fileList().path(0).toString());
        assertThat(source.metadata().schema().stream().map(DatasetField::name).toList(), hasItem("from_2025"));
        assertThat(source.metadata().schema().stream().map(DatasetField::name).toList(), not(hasItem("from_2024")));
    }

    /**
     * #160485 withheld hints from the declared-mapping rail. A partition hint must still
     * narrow that listing: schema comes from the mapping, but the files charged and the
     * coercibility file are the query's.
     */
    public void testAPartitionHintNarrowsTheDeclaredMappingListing() throws Exception {
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/year=2024/a.parquet", 100),
            entry("s3://bucket/data/year=2025/b.parquet", 200)
        );
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        schemas.put("s3://bucket/data/year=2024/a.parquet", schema);
        schemas.put("s3://bucket/data/year=2025/b.parquet", schema);
        DatasetMapping mapping = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.FALSE, Map.of("x", new DatasetFieldMapping("integer", null)))
        );
        var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
            "year",
            PartitionFilterHintExtractor.Operator.EQUALS,
            List.of(2025)
        );
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        config.put(PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE, 2);

        String glob = PREFIX + "year=*/*.parquet";
        ExternalSourceResolver resolver = createResolver(
            schemas,
            Map.of(PREFIX, listing, "s3://bucket/data/year=2025/", List.of(entry("s3://bucket/data/year=2025/b.parquet", 200)))
        );
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(
            resolver,
            List.of(glob),
            Map.of(glob, config),
            Map.of(glob, List.of(hint)),
            Map.of(glob, mapping),
            Set.of(),
            Set.of(),
            future
        );

        ExternalSourceResolution.ResolvedSource source = soleResolvedSource(future.actionGet(), glob);
        assertEquals("declared mapping must still list only the matching folder", 1, source.fileList().fileCount());
        assertEquals("s3://bucket/data/year=2025/b.parquet", source.fileList().path(0).toString());
    }

    /**
     * Production VPC: default {@code first_file_wins} plus dashboard {@code DATE_EXTRACT} filters on
     * hive {@code year}/{@code month}/{@code day}. GlobExpander already keeps 24 hourly files; the
     * resolver must hand those hints to listing or the charge stays on the whole year.
     */
    public void testVpcHourlyHiveFoldedHintsListTwentyFourFilesOnDefaultFfw() throws Exception {
        String glob = "s3://bucket/data/year=*/month=*/day=*/hour=*/*.parquet";
        List<StorageEntry> files = GlobExpanderTests.hourlyHiveYear(2026, "f.parquet");
        assertEquals(365 * 24, files.size());
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));
        Map<String, List<DatasetField>> schemas = new HashMap<>(files.size());
        for (StorageEntry file : files) {
            schemas.put(file.path().toString(), schema);
        }

        LogicalPlan plan = vpcDashboardFilterPlan(glob);
        Map<String, List<PartitionFilterHintExtractor.PartitionFilterHint>> hints = PartitionFilterHintExtractor.extract(
            FoldDateFunctionFiltersForListing.fold(plan, TEST_CFG, new EsqlFunctionRegistry())
        );
        List<PartitionFilterHintExtractor.PartitionFilterHint> pathHints = hints.get(glob);
        assertNotNull("folded DATE_EXTRACT filters must become listing hints", pathHints);
        assertEquals(3, pathHints.size());
        assertEquals(List.of(2026L), pathHints.get(0).values());
        assertEquals(List.of(7L), pathHints.get(1).values());
        assertEquals(List.of(13L), pathHints.get(2).values());

        CircuitBreaker wide = requestBreaker("1gb");
        AtomicInteger metadataReads = new AtomicInteger();
        ExternalSourceResolver resolver = planningResolver(schemas, Map.of("s3://bucket/data/", files), wide, metadataReads);
        EsqlExecutionInfo info = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ExternalPlanningReservation reservation = bindPlanning(resolver, info, wide);

        // null pathsRequiringStats is legacy eager-all (unbounded). The soak billed the year on that rail.
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>()), hints, null, null, future);
        FileList listing = soleResolvedSource(future.actionGet(), glob).fileList();
        assertEquals("default FFW must list the hinted day, not the year", 24, listing.fileCount());
        for (int i = 0; i < listing.fileCount(); i++) {
            assertTrue(listing.path(i).toString().startsWith("s3://bucket/data/year=2026/month=07/day=13/"));
        }

        // planningBytes of the 24-file listing, vs the year listing's per-entry credit. Avoids
        // SCHEMA_MAP_BYTES_PER_FILE (private) and the stub's ~6.1 MB walk leftover on queryHeld.
        assertThat(listing.planningBytes(), lessThan(2_000_000L));
        assertThat(listing.planningBytes() * 50, lessThan(365L * 24 * FileList.LISTING_BYTES_PER_ENTRY));
        assertThat(reservation.queryHeld(), greaterThan(0L));
        assertThat(metadataReads.get(), greaterThan(0));

        // Production EsqlSession always passes a non-null set. LIMIT panels are bounded
        // (sampleSize=1000); 24 still fits. Lock that rail separately so a cache hit on the
        // eager listing cannot stand in for it.
        ExternalSourceResolver bounded = createResolver(schemas, Map.of("s3://bucket/data/", files));
        PlainActionFuture<ExternalSourceResolution> boundedFuture = new PlainActionFuture<>();
        resolvePaths(bounded, List.of(glob), Map.of(glob, new HashMap<>()), hints, null, Set.of(), boundedFuture);
        assertEquals(
            "bounded FFW (no eager stats) must still list the hinted day",
            24,
            soleResolvedSource(boundedFuture.actionGet(), glob).fileList().fileCount()
        );
    }

    /**
     * Wildcard-folder CSV {@code EAGER_STATS} with {@code external_paged_reducers = true} must bound
     * Phase 1 to {@code partition_sample_size} (whether 1 or >1, reading only the anchor file) instead of
     * holding the full listing on {@link ExternalPlanningReservation}, for both inferred FFW and strict
     * declared CSV — including a {@link RangeAwareFormatReader} whose {@link AggregatePushdownSupport}
     * does not apply implicit nulls (text reader with byte-range splits). With
     * {@code external_paged_reducers = false} or a footer-stats reader (Parquet), {@code EAGER_STATS}
     * still lists {@code UNBOUNDED}.
     */
    public void testWildcardCsvEagerStatsBoundsPhase1ToSampleSizeWhenPagedReducersEnabled() throws Exception {
        String csvGlob = "s3://bucket/csv/*/*.csv";
        String rangeTextGlob = "s3://bucket/rangetext/*/*.rcsv";
        String pqGlob = "s3://bucket/pq/*/*.parquet";
        List<StorageEntry> csvFiles = new ArrayList<>();
        List<StorageEntry> rangeTextFiles = new ArrayList<>();
        List<StorageEntry> pqFiles = new ArrayList<>();
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));
        for (int folder = 0; folder < 10; folder++) {
            for (int f = 0; f < 4; f++) {
                String csvPath = String.format(Locale.ROOT, "s3://bucket/csv/f%02d/part-%02d.csv", folder, f);
                csvFiles.add(entry(csvPath, 100));
                schemas.put(csvPath, schema);
                String rangeTextPath = String.format(Locale.ROOT, "s3://bucket/rangetext/f%02d/part-%02d.rcsv", folder, f);
                rangeTextFiles.add(entry(rangeTextPath, 100));
                schemas.put(rangeTextPath, schema);
                String pqPath = String.format(Locale.ROOT, "s3://bucket/pq/f%02d/part-%02d.parquet", folder, f);
                pqFiles.add(entry(pqPath, 100));
                schemas.put(pqPath, schema);
            }
        }
        Map<String, List<StorageEntry>> listings = Map.of(
            "s3://bucket/csv/",
            csvFiles,
            "s3://bucket/rangetext/",
            rangeTextFiles,
            "s3://bucket/pq/",
            pqFiles
        );
        CircuitBreaker wide = requestBreaker("1gb");
        BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(wide).build();
        StubStorageProvider storageProvider = new StubStorageProvider(listings, schemas);
        AtomicInteger csvReads = new AtomicInteger();
        AtomicInteger pqReads = new AtomicInteger();
        StubFormatReader csvReader = new StubFormatReader(schemas) {
            @Override
            public SourceMetadata metadata(StorageObject object) {
                csvReads.incrementAndGet();
                return new SimpleSourceMetadata(schemas.get(object.path().toString()), "csv", object.path().toString());
            }

            @Override
            public AggregatePushdownSupport aggregatePushdownSupport() {
                return new TextAggregatePushdownSupport();
            }

            @Override
            public String formatName() {
                return "csv";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".csv");
            }
        };
        class StubRangeReader extends StubFormatReader implements RangeAwareFormatReader {
            private final AggregatePushdownSupport pushdownSupport;
            private final String format;
            private final List<String> exts;

            StubRangeReader(
                Map<String, List<DatasetField>> schemasByPath,
                AggregatePushdownSupport pushdownSupport,
                String format,
                List<String> exts
            ) {
                super(schemasByPath);
                this.pushdownSupport = pushdownSupport;
                this.format = format;
                this.exts = exts;
            }

            @Override
            public SourceMetadata metadata(StorageObject object) {
                pqReads.incrementAndGet();
                return new SimpleSourceMetadata(schemas.get(object.path().toString()), format, object.path().toString());
            }

            @Override
            public AggregatePushdownSupport aggregatePushdownSupport() {
                return pushdownSupport;
            }

            @Override
            public String formatName() {
                return format;
            }

            @Override
            public List<String> fileExtensions() {
                return exts;
            }

            @Override
            public List<SplitRange> discoverSplitRanges(StorageObject object) {
                return List.of();
            }

            @Override
            public CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) {
                throw new UnsupportedOperationException();
            }
        }
        StubRangeReader rangeTextReader = new StubRangeReader(schemas, new TextAggregatePushdownSupport(), "rcsv", List.of(".rcsv"));
        StubRangeReader pqReader = new StubRangeReader(
            schemas,
            (aggregates, groupings) -> AggregatePushdownSupport.Pushability.YES,
            "parquet",
            List.of(".parquet")
        );
        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of("csv", ".csv"), FormatSpec.of("rcsv", ".rcsv"), FormatSpec.of("parquet", ".parquet"));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", stubStorageProviderFactory(storageProvider));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of("csv", (s, bf) -> csvReader, "rcsv", (s, bf) -> rangeTextReader, "parquet", (s, bf) -> pqReader);
            }
        };
        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceModule module = new DataSourceModule(
            plugins,
            DataSourceCapabilities.build(plugins),
            Settings.EMPTY,
            factory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false
        );

        // Baseline: CSV EAGER_STATS with externalPagedReducers=false lists UNBOUNDED (40 files).
        ExternalSourceResolver unpaged = new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module, Settings.EMPTY, null);
        ExternalPlanningReservation unpagedRes = bindPlanning(
            unpaged,
            new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER),
            wide
        );
        ExternalSourceSpec csvSample1 = new ExternalSourceSpec(
            csvGlob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        PlainActionFuture<ExternalSourceResolution> unpagedFut = new PlainActionFuture<>();
        unpaged.resolve(List.of(csvSample1), null, null, Set.of(csvSample1), Set.of(), null, false, unpagedFut);
        FileList unpagedList = soleResolvedSource(unpagedFut.actionGet(), csvGlob).fileList();
        assertEquals(40, unpagedList.fileCount());
        assertFalse(unpagedList.isTruncated());
        long fullCsvHeld = unpagedRes.queryHeld();
        unpagedRes.close();

        // Paged CSV EAGER_STATS with sample_size=1 bounds listing to 1 file and queryHeld below full listing.
        ExternalSourceResolver paged1 = new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module, Settings.EMPTY, null);
        ExternalPlanningReservation paged1Res = bindPlanning(
            paged1,
            new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER),
            wide
        );
        csvReads.set(0);
        PlainActionFuture<ExternalSourceResolution> paged1Fut = new PlainActionFuture<>();
        paged1.resolve(List.of(csvSample1), null, null, Set.of(csvSample1), Set.of(), null, true, paged1Fut);
        ExternalSourceResolution.ResolvedSource paged1Src = soleResolvedSource(paged1Fut.actionGet(), csvGlob);
        assertEquals(1, paged1Src.fileList().fileCount());
        assertTrue(paged1Src.fileList().isTruncated());
        assertEquals(Boolean.TRUE, paged1Src.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL));
        assertEquals(1, csvReads.get());
        assertThat(paged1Res.queryHeld(), lessThan(fullCsvHeld));
        paged1Res.close();

        // sample_size=2 bounds listing to 2 files and still reads only the anchor (no stats gather on truncated prefix).
        ExternalSourceResolver paged2 = new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module, Settings.EMPTY, null);
        ExternalSourceSpec csvSample2 = new ExternalSourceSpec(
            csvGlob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 2)
        );
        csvReads.set(0);
        PlainActionFuture<ExternalSourceResolution> paged2Fut = new PlainActionFuture<>();
        paged2.resolve(List.of(csvSample2), null, null, Set.of(csvSample2), Set.of(), null, true, paged2Fut);
        ExternalSourceResolution.ResolvedSource paged2Src = soleResolvedSource(paged2Fut.actionGet(), csvGlob);
        assertEquals(2, paged2Src.fileList().fileCount());
        assertTrue(paged2Src.fileList().isTruncated());
        assertEquals(Boolean.TRUE, paged2Src.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL));
        assertEquals(1, csvReads.get());

        // Strict declared CSV also bounds Phase 1 to sample_size when externalPagedReducers=true.
        ExternalSourceResolver strictPaged = new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module, Settings.EMPTY, null);
        DatasetMapping strictMapping = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.FALSE, Map.of("x", new DatasetFieldMapping("integer", null)))
        );
        PlainActionFuture<ExternalSourceResolution> strictFut = new PlainActionFuture<>();
        strictPaged.resolve(List.of(csvSample1), null, Map.of(csvGlob, strictMapping), Set.of(csvSample1), Set.of(), null, true, strictFut);
        ExternalSourceResolution.ResolvedSource strictSrc = soleResolvedSource(strictFut.actionGet(), csvGlob);
        assertEquals(1, strictSrc.fileList().fileCount());
        assertTrue(strictSrc.fileList().isTruncated());
        assertEquals(Boolean.TRUE, strictSrc.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL));

        // Guard: RangeAwareFormatReader with TextAggregatePushdownSupport keeps paging Phase 1.
        ExternalSourceResolver rangeTextPaged = new ExternalSourceResolver(
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            module,
            Settings.EMPTY,
            null
        );
        ExternalSourceSpec rangeTextSpec = new ExternalSourceSpec(
            rangeTextGlob,
            Map.of("format", "rcsv", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        PlainActionFuture<ExternalSourceResolution> rangeTextFut = new PlainActionFuture<>();
        rangeTextPaged.resolve(List.of(rangeTextSpec), null, null, Set.of(rangeTextSpec), Set.of(), null, true, rangeTextFut);
        ExternalSourceResolution.ResolvedSource rangeTextSrc = soleResolvedSource(rangeTextFut.actionGet(), rangeTextGlob);
        assertEquals(1, rangeTextSrc.fileList().fileCount());
        assertTrue(rangeTextSrc.fileList().isTruncated());

        // Footer-stats reader (Parquet) also bounds Phase 1 when externalPagedReducers=true,
        // and stays UNBOUNDED when externalPagedReducers=false.
        ExternalSourceResolver pqPaged = new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module, Settings.EMPTY, null);
        ExternalSourceSpec pqSpec = new ExternalSourceSpec(
            pqGlob,
            Map.of("format", "parquet", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        PlainActionFuture<ExternalSourceResolution> pqFut = new PlainActionFuture<>();
        pqPaged.resolve(List.of(pqSpec), null, null, Set.of(pqSpec), Set.of(), null, true, pqFut);
        FileList pqList = soleResolvedSource(pqFut.actionGet(), pqGlob).fileList();
        assertEquals(1, pqList.fileCount());
        assertTrue(pqList.isTruncated());

        PlainActionFuture<ExternalSourceResolution> pqEagerFut = new PlainActionFuture<>();
        pqPaged.resolve(List.of(pqSpec), null, null, Set.of(pqSpec), Set.of(), null, false, pqEagerFut);
        FileList pqEagerList = soleResolvedSource(pqEagerFut.actionGet(), pqGlob).fileList();
        assertEquals(40, pqEagerList.fileCount());
        assertFalse(pqEagerList.isTruncated());
    }

    public void testThrowingFindByNameReleasesProviderLeaseAndCompletesOnce() throws Exception {
        AtomicInteger providersCreated = new AtomicInteger();
        AtomicInteger providersClosed = new AtomicInteger();
        StorageProviderFactory trackedFactory = new StorageProviderFactory() {
            @Override
            public StorageProvider create(Settings settings) {
                return new StubStorageProvider(Map.of(), Map.of());
            }

            @Override
            public Configured<StorageProvider> createTrackingConsumedKeys(Settings settings, Map<String, Object> config) {
                providersCreated.incrementAndGet();
                StubStorageProvider provider = new StubStorageProvider(Map.of(), Map.of()) {
                    @Override
                    public void close() {
                        providersClosed.incrementAndGet();
                    }
                };
                return new Configured<>(
                    provider,
                    Set.copyOf(config.keySet()),
                    Configured.identityOf(config, Set.of("endpoint", "region")),
                    ""
                );
            }
        };
        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of("csv", ".csv"), FormatSpec.of("boom", ".boom"));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", trackedFactory);
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of(
                    "csv",
                    (s, bf) -> new StubFormatReader(Map.of()),
                    "boom",
                    (s, bf) -> { throw new IllegalStateException("lazy boom"); }
                );
            }
        };
        CircuitBreaker wide = requestBreaker("1gb");
        BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(wide).build();
        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceModule module = new DataSourceModule(
            plugins,
            DataSourceCapabilities.build(plugins),
            Settings.EMPTY,
            factory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false
        );
        ExternalSourceResolver resolver = new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module, Settings.EMPTY, null);
        ExternalSourceSpec spec = new ExternalSourceSpec(
            "s3://bucket/data/*.csv,s3://bucket/data/*.boom",
            Map.of("region", "us-east-1", "schema_resolution", "first_file_wins")
        );
        AtomicInteger completions = new AtomicInteger();
        AtomicReference<Exception> failure = new AtomicReference<>();
        ActionListener<ExternalSourceResolution> listener = ActionListener.wrap(r -> completions.incrementAndGet(), e -> {
            completions.incrementAndGet();
            failure.set(e);
        });
        resolver.resolve(List.of(spec), null, null, Set.of(spec), Set.of(), null, true, listener);
        assertEquals("listener must complete exactly once", 1, completions.get());
        assertNotNull(failure.get());
        assertThat(failure.get().getMessage(), containsString("lazy boom"));

        module.close();
        assertEquals("must fail format resolution before borrowing storage provider", 0, providersCreated.get());
        assertEquals(
            "pooled storage provider lease must be released when format resolution fails",
            providersCreated.get(),
            providersClosed.get()
        );
    }

    public void testPagedCsvEagerStatsInferredPartitionsCompressedAndExactSample() throws Exception {
        String inferredGlob = "s3://bucket/inferred/*/*.csv";
        String mismatchGlob = "s3://bucket/mismatch/*/*.csv";
        String gzGlob = "s3://bucket/csvgz/*/*.csv.gz";
        String eqWalkGlob = "s3://bucket/eqwalk/**" + "/*.csv";
        String eqFlatGlob = "s3://bucket/eqflat/*/*.csv";

        List<StorageEntry> inferredFiles = List.of(
            entry("s3://bucket/inferred/p=1/a.csv", 100),
            entry("s3://bucket/inferred/p=us/b.csv", 100)
        );
        List<StorageEntry> mismatchFiles = List.of(
            entry("s3://bucket/mismatch/p=1/a.csv", 100),
            entry("s3://bucket/mismatch/q=us/b.csv", 100)
        );
        List<StorageEntry> gzFiles = List.of(
            entry("s3://bucket/csvgz/f00/part-00.csv.gz", 100),
            entry("s3://bucket/csvgz/f00/part-01.csv.gz", 100),
            entry("s3://bucket/csvgz/f01/part-00.csv.gz", 100),
            entry("s3://bucket/csvgz/f01/part-01.csv.gz", 100)
        );
        List<StorageEntry> eqWalk2024 = List.of(
            entry("s3://bucket/eqwalk/year=2024/part-00.csv", 100),
            entry("s3://bucket/eqwalk/year=2024/part-01.csv", 100),
            entry("s3://bucket/eqwalk/year=2024/part-02.csv", 100),
            entry("s3://bucket/eqwalk/year=2024/part-03.csv", 100)
        );
        List<StorageEntry> eqWalk2023 = List.of(entry("s3://bucket/eqwalk/year=2023/other.csv", 100));
        List<StorageEntry> eqWalkAll = new ArrayList<>(eqWalk2024);
        eqWalkAll.addAll(eqWalk2023);
        List<StorageEntry> eqFlatFiles = List.of(
            entry("s3://bucket/eqflat/f00/part-00.csv", 100),
            entry("s3://bucket/eqflat/f00/part-01.csv", 100),
            entry("s3://bucket/eqflat/f01/part-00.csv", 100),
            entry("s3://bucket/eqflat/f01/part-01.csv", 100)
        );

        Map<String, List<DatasetField>> schemas = new HashMap<>();
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));
        List<DatasetField> mismatchSchema = List.of(attr("p", DataType.INTEGER), attr("id", DataType.INTEGER));
        for (StorageEntry e : inferredFiles) {
            schemas.put(e.path().toString(), schema);
        }
        for (StorageEntry e : mismatchFiles) {
            schemas.put(e.path().toString(), mismatchSchema);
        }
        for (StorageEntry e : gzFiles) {
            schemas.put(e.path().toString(), schema);
        }
        for (StorageEntry e : eqWalkAll) {
            schemas.put(e.path().toString(), schema);
        }
        for (StorageEntry e : eqFlatFiles) {
            schemas.put(e.path().toString(), schema);
        }

        Map<String, List<StorageEntry>> listings = Map.of(
            "s3://bucket/inferred/",
            inferredFiles,
            "s3://bucket/mismatch/",
            mismatchFiles,
            "s3://bucket/csvgz/",
            gzFiles,
            "s3://bucket/eqwalk/",
            eqWalkAll,
            "s3://bucket/eqwalk/year=2024/",
            eqWalk2024,
            "s3://bucket/eqwalk/year=2023/",
            eqWalk2023,
            "s3://bucket/eqflat/",
            eqFlatFiles
        );
        CircuitBreaker wide = requestBreaker("1gb");
        StubStorageProvider storageProvider = new StubStorageProvider(listings, schemas) {
            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
                String p = prefix.toString().endsWith("/") ? prefix.toString() : prefix.toString() + "/";
                return super.listObjects(StoragePath.of(p), recursive);
            }

            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) {
                String p = prefix.toString().endsWith("/") ? prefix.toString() : prefix.toString() + "/";
                if ("s3://bucket/eqwalk/".equals(p)) {
                    return new StorageChildren(
                        List.of(),
                        List.of(StoragePath.of("s3://bucket/eqwalk/year=2024"), StoragePath.of("s3://bucket/eqwalk/year=2023"))
                    );
                }
                if ("s3://bucket/eqwalk/year=2024/".equals(p)) {
                    return new StorageChildren(eqWalk2024, List.of());
                }
                if ("s3://bucket/eqwalk/year=2023/".equals(p)) {
                    return new StorageChildren(eqWalk2023, List.of());
                }
                return null;
            }
        };
        AtomicInteger csvReads = new AtomicInteger();
        StubFormatReader csvReader = csvStatsStubReader(schemas, csvReads);
        DataSourceModule module = csvDataSourceModule(storageProvider, csvReader, wide, true);

        // Predicate checks for Hive-only sample eligibility.
        assertTrue(ExternalSourceResolver.hivePartitionSchemaSampleable(Map.of("partition_detection", "hive")));
        assertTrue(ExternalSourceResolver.hivePartitionSchemaSampleable(Map.of()));
        assertTrue(ExternalSourceResolver.hivePartitionSchemaSampleable(Map.of("partition_detection", "auto")));
        assertTrue(
            ExternalSourceResolver.hivePartitionSchemaSampleable(Map.of("partition_detection", "auto", "partition_path", "literal_only"))
        );
        assertFalse(
            ExternalSourceResolver.hivePartitionSchemaSampleable(Map.of("partition_detection", "auto", "partition_path", "{year}"))
        );
        assertFalse(
            ExternalSourceResolver.hivePartitionSchemaSampleable(Map.of("partition_detection", "template", "partition_path", "{year}"))
        );
        assertFalse(ExternalSourceResolver.hivePartitionSchemaSampleable(Map.of("partition_detection", "none")));

        // 1a. Inferred Hive partition column (p=1, p=us): EAGER_STATS lists fully while keeping the sample-inferred schema.
        ExternalSourceSpec inferredSpec = new ExternalSourceSpec(
            inferredGlob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        ExternalSourceResolver unpagedInferred = newResolver(module);
        ExternalPlanningReservation unpagedRes = bindPlanning(
            unpagedInferred,
            new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER),
            wide
        );
        PlainActionFuture<ExternalSourceResolution> unpagedFut = new PlainActionFuture<>();
        unpagedInferred.resolve(List.of(inferredSpec), null, null, Set.of(inferredSpec), Set.of(), null, false, unpagedFut);
        long expectedUnboundedHeld = unpagedRes.queryHeld();
        unpagedRes.close();

        ExternalSourceResolver pagedInferred = newResolver(module);
        ExternalPlanningReservation pagedRes = bindPlanning(
            pagedInferred,
            new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER),
            wide
        );
        PlainActionFuture<ExternalSourceResolution> pagedInferredFut = new PlainActionFuture<>();
        pagedInferred.resolve(List.of(inferredSpec), null, null, Set.of(inferredSpec), Set.of(), null, true, pagedInferredFut);
        ExternalSourceResolution.ResolvedSource inferredSrc = soleResolvedSource(pagedInferredFut.actionGet(), inferredGlob);
        assertEquals(2, inferredSrc.fileList().fileCount());
        assertFalse(inferredSrc.fileList().isTruncated());
        assertNull(inferredSrc.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL));
        assertEquals(
            DataType.INTEGER,
            inferredSrc.metadata().schema().stream().filter(f -> "p".equals(f.name())).findFirst().orElseThrow().dataType()
        );
        assertThat(pagedRes.queryHeld(), lessThanOrEqualTo(expectedUnboundedHeld));
        pagedRes.close();

        // 1b. Declared partition_types on a Hive-only dataset: EAGER_STATS lists fully so warm aggregates stay complete.
        ExternalSourceSpec declaredSpec = new ExternalSourceSpec(
            inferredGlob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1, "partition_types", "p:keyword")
        );
        PlainActionFuture<ExternalSourceResolution> declaredFut = new PlainActionFuture<>();
        newResolver(module).resolve(List.of(declaredSpec), null, null, Set.of(declaredSpec), Set.of(), null, true, declaredFut);
        ExternalSourceResolution.ResolvedSource declaredSrc = soleResolvedSource(declaredFut.actionGet(), inferredGlob);
        assertEquals(2, declaredSrc.fileList().fileCount());
        assertFalse(declaredSrc.fileList().isTruncated());
        assertNull(declaredSrc.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL));
        assertEquals(
            DataType.KEYWORD,
            declaredSrc.metadata().schema().stream().filter(f -> "p".equals(f.name())).findFirst().orElseThrow().dataType()
        );

        // 1c. Mismatched partition keys (p=1 vs q=us) with declared partition_types=p:keyword: EAGER_STATS lists fully
        // while keeping p from the sample so stats and row queries expose the same partition column.
        ExternalSourceSpec mismatchSpec = new ExternalSourceSpec(
            mismatchGlob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1, "partition_types", "p:keyword")
        );
        PlainActionFuture<ExternalSourceResolution> mismatchFut = new PlainActionFuture<>();
        newResolver(module).resolve(List.of(mismatchSpec), null, null, Set.of(mismatchSpec), Set.of(), null, true, mismatchFut);
        ExternalSourceResolution.ResolvedSource mismatchSrc = soleResolvedSource(mismatchFut.actionGet(), mismatchGlob);
        assertEquals(2, mismatchSrc.fileList().fileCount());
        assertFalse(mismatchSrc.fileList().isTruncated());
        assertEquals(Map.of("p", DataType.KEYWORD), mismatchSrc.fileList().partitionMetadata().partitionColumns());
        assertEquals("1", mismatchSrc.fileList().partitionMetadata().valuesAsMap(0).get("p"));
        assertNull(mismatchSrc.fileList().partitionMetadata().valuesAsMap(1).get("p"));
        assertEquals(
            DataType.KEYWORD,
            mismatchSrc.metadata().schema().stream().filter(f -> "p".equals(f.name())).findFirst().orElseThrow().dataType()
        );

        // 1d. AUTO with a usable partition_path still re-lists UNBOUNDED (full listing collapses Hive / keeps template safety).
        ExternalSourceSpec autoTmplSpec = new ExternalSourceSpec(
            inferredGlob,
            Map.of(
                "format",
                "csv",
                "schema_resolution",
                "first_file_wins",
                "partition_sample_size",
                1,
                "partition_detection",
                "auto",
                "partition_path",
                "{p}"
            )
        );
        PlainActionFuture<ExternalSourceResolution> autoTmplFut = new PlainActionFuture<>();
        newResolver(module).resolve(List.of(autoTmplSpec), null, null, Set.of(autoTmplSpec), Set.of(), null, true, autoTmplFut);
        ExternalSourceResolution.ResolvedSource autoTmplSrc = soleResolvedSource(autoTmplFut.actionGet(), inferredGlob);
        assertEquals(2, autoTmplSrc.fileList().fileCount());
        assertFalse(autoTmplSrc.fileList().isTruncated());
        assertNull(autoTmplSrc.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL));

        // 2. Compressed .csv.gz without explicit format bounds Phase 1 when externalPagedReducers=true.
        ExternalSourceSpec gzSpec = new ExternalSourceSpec(
            gzGlob,
            Map.of("schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        PlainActionFuture<ExternalSourceResolution> gzFut = new PlainActionFuture<>();
        newResolver(module).resolve(List.of(gzSpec), null, null, Set.of(gzSpec), Set.of(), null, true, gzFut);
        ExternalSourceResolution.ResolvedSource gzSrc = soleResolvedSource(gzFut.actionGet(), gzGlob);
        assertEquals(1, gzSrc.fileList().fileCount());
        assertTrue(gzSrc.fileList().isTruncated());
        assertEquals(Boolean.TRUE, gzSrc.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL));

        // 3a. Exact-size sample on walk with known EOF keeps complete listing and stats shortcut (no relist).
        ExternalSourceSpec eqWalkSpec = new ExternalSourceSpec(
            eqWalkGlob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 4, "partition_types", "year:integer")
        );
        var yearHint = new PartitionFilterHintExtractor.PartitionFilterHint(
            "year",
            PartitionFilterHintExtractor.Operator.EQUALS,
            List.of(2024)
        );
        csvReads.set(0);
        PlainActionFuture<ExternalSourceResolution> eqWalkFut = new PlainActionFuture<>();
        newResolver(module).resolve(
            List.of(eqWalkSpec),
            Map.of(eqWalkSpec, List.of(yearHint)),
            null,
            Set.of(eqWalkSpec),
            Set.of(),
            null,
            true,
            eqWalkFut
        );
        ExternalSourceResolution.ResolvedSource eqWalkSrc = soleResolvedSource(eqWalkFut.actionGet(), eqWalkGlob);
        assertEquals(4, eqWalkSrc.fileList().fileCount());
        assertFalse(eqWalkSrc.fileList().isTruncated());
        assertNull(eqWalkSrc.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL));
        assertEquals(5, csvReads.get());

        // 3b. Exact-size sample on flat drain (EOF unknown at kept == maxFiles) stays truncated and skips full stats.
        ExternalSourceSpec eqFlatSpec = new ExternalSourceSpec(
            eqFlatGlob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 4)
        );
        csvReads.set(0);
        PlainActionFuture<ExternalSourceResolution> eqFlatFut = new PlainActionFuture<>();
        newResolver(module).resolve(List.of(eqFlatSpec), null, null, Set.of(eqFlatSpec), Set.of(), null, true, eqFlatFut);
        ExternalSourceResolution.ResolvedSource eqFlatSrc = soleResolvedSource(eqFlatFut.actionGet(), eqFlatGlob);
        assertEquals(4, eqFlatSrc.fileList().fileCount());
        assertTrue(eqFlatSrc.fileList().isTruncated());
        assertEquals(Boolean.TRUE, eqFlatSrc.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL));
        assertEquals(1, csvReads.get());
    }

    public void testPagedCsvEagerStatsSampleBreakerRefundAndFailureRelease() throws Exception {
        String partitionedGlob = "s3://bucket/inferred/*/*.csv";
        String flatGlob = "s3://bucket/flat/*/*.csv";
        List<StorageEntry> partitionedFiles = List.of(
            entry("s3://bucket/inferred/p=1/a.csv", 100),
            entry("s3://bucket/inferred/p=us/b.csv", 100)
        );
        List<StorageEntry> flatFiles = List.of(entry("s3://bucket/flat/f00/a.csv", 100), entry("s3://bucket/flat/f01/b.csv", 100));
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));
        for (StorageEntry e : partitionedFiles) {
            schemas.put(e.path().toString(), schema);
        }
        for (StorageEntry e : flatFiles) {
            schemas.put(e.path().toString(), schema);
        }
        Map<String, List<StorageEntry>> listings = Map.of("s3://bucket/inferred/", partitionedFiles, "s3://bucket/flat/", flatFiles);

        // Measure the peak breaker usage of the full listing + stats gather on a wide breaker.
        CircuitBreaker baseWide = requestBreaker("1gb");
        AtomicLong widePeak = new AtomicLong();
        CircuitBreaker wide = trackingBreaker(baseWide, widePeak, new AtomicInteger());
        ExternalSourceResolver wideResolver = newResolver(
            csvDataSourceModule(new StubStorageProvider(listings, schemas), csvStatsStubReader(schemas, new AtomicInteger()), wide, false)
        );
        ExternalPlanningReservation wideRes = bindPlanning(
            wideResolver,
            new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER),
            wide
        );
        // Retargeted to AUTO + usable partition_path so the Phase-1 sample re-list path is exercised after
        // Hive-only strategies keep their sample bound.
        ExternalSourceSpec partSpec = new ExternalSourceSpec(
            partitionedGlob,
            Map.of(
                "format",
                "csv",
                "schema_resolution",
                "first_file_wins",
                "partition_sample_size",
                1,
                "partition_detection",
                "auto",
                "partition_path",
                "{p}"
            )
        );
        PlainActionFuture<ExternalSourceResolution> wideFut = new PlainActionFuture<>();
        wideResolver.resolve(List.of(partSpec), null, null, Set.of(partSpec), Set.of(), null, false, wideFut);
        soleResolvedSource(wideFut.actionGet(), partitionedGlob);
        long fullListBytes = wideRes.queryHeld();
        long fullPeakBytes = widePeak.get();
        wideRes.close();

        // 1. Tight breaker that only fits the full listing once the sample is refunded; assert 0 used at re-list entry.
        CircuitBreaker tight = requestBreaker(fullPeakBytes + "b");
        List<Long> usedAtListEntry = new ArrayList<>();
        StubStorageProvider tightProvider = new StubStorageProvider(listings, schemas) {
            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
                usedAtListEntry.add(tight.getUsed());
                return super.listObjects(prefix, recursive);
            }
        };
        ExternalSourceResolver tightResolver = newResolver(
            csvDataSourceModule(tightProvider, csvStatsStubReader(schemas, new AtomicInteger()), tight, false)
        );
        ExternalPlanningReservation tightRes = bindPlanning(
            tightResolver,
            new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER),
            tight
        );
        PlainActionFuture<ExternalSourceResolution> tightFut = new PlainActionFuture<>();
        tightResolver.resolve(List.of(partSpec), null, null, Set.of(partSpec), Set.of(), null, true, tightFut);
        assertEquals(2, soleResolvedSource(tightFut.actionGet(), partitionedGlob).fileList().fileCount());
        assertEquals(2, usedAtListEntry.size());
        assertEquals("sample charge must be refunded before re-list entry", 0L, usedAtListEntry.get(1).longValue());
        assertEquals(fullListBytes, tight.getUsed());
        tightRes.close();
        assertEquals(0L, tight.getUsed());

        // 2. Failed sample after retaining entries against sampleRun must release sample charge before query cleanup.
        // GlobExpander reserves listing memory in batches of 1000, so sample size 1002 over 1003 files charges
        // sampleRun at seen == 1001 before failing mid-sample.
        String failGlob = "s3://bucket/fail/*/*.csv";
        List<StorageEntry> failFiles = new ArrayList<>(1003);
        Map<String, List<DatasetField>> failSchemas = new HashMap<>(1003);
        for (int i = 0; i < 1003; i++) {
            String path = String.format(Locale.ROOT, "s3://bucket/fail/f%04d/a.csv", i);
            failFiles.add(entry(path, 100));
            failSchemas.put(path, schema);
        }
        CircuitBreaker failBreaker = requestBreaker("1gb");
        StubStorageProvider failingProvider = new StubStorageProvider(Map.of("s3://bucket/fail/", failFiles), failSchemas) {
            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
                StorageIterator delegate = super.listObjects(prefix, recursive);
                return new StorageIterator() {
                    int seen = 0;

                    @Override
                    public boolean hasNext() {
                        if (seen >= 1001) {
                            assertThat("sample run must hold breaker bytes before failing", failBreaker.getUsed(), greaterThan(0L));
                            throw new RuntimeException("sample list boom");
                        }
                        return delegate.hasNext();
                    }

                    @Override
                    public StorageEntry next() {
                        seen++;
                        return delegate.next();
                    }

                    @Override
                    public void close() throws IOException {
                        delegate.close();
                    }
                };
            }
        };
        ExternalSourceResolver failResolver = newResolver(
            csvDataSourceModule(failingProvider, csvStatsStubReader(failSchemas, new AtomicInteger()), failBreaker, false)
        );
        ExternalPlanningReservation failRes = bindPlanning(
            failResolver,
            new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER),
            failBreaker
        );
        ExternalSourceSpec failSpec = new ExternalSourceSpec(
            failGlob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1002)
        );
        PlainActionFuture<ExternalSourceResolution> failFut = new PlainActionFuture<>();
        failResolver.resolve(List.of(failSpec), null, null, Set.of(failSpec), Set.of(), null, true, failFut);
        RuntimeException err = expectThrows(RuntimeException.class, failFut::actionGet);
        assertThat(err.getMessage(), containsString("sample list boom"));
        assertEquals("failed sample must release breaker usage before query cleanup", 0L, failBreaker.getUsed());
        assertEquals(0L, failRes.queryHeld());
        failRes.close();

        // 3. Accepted bounded sample adopts reservation continuously without refunding and re-admitting.
        CircuitBreaker baseAcceptedBreaker = requestBreaker("1gb");
        AtomicInteger negativeAdjustments = new AtomicInteger();
        CircuitBreaker trackingBreaker = trackingBreaker(baseAcceptedBreaker, new AtomicLong(), negativeAdjustments);
        ExternalSourceResolver acceptedResolver = newResolver(
            csvDataSourceModule(
                new StubStorageProvider(listings, schemas),
                csvStatsStubReader(schemas, new AtomicInteger()),
                trackingBreaker,
                false
            )
        );
        ExternalPlanningReservation acceptedRes = bindPlanning(
            acceptedResolver,
            new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER),
            trackingBreaker
        );
        ExternalSourceSpec flatSpec = new ExternalSourceSpec(
            flatGlob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
        );
        PlainActionFuture<ExternalSourceResolution> acceptedFut = new PlainActionFuture<>();
        acceptedResolver.resolve(List.of(flatSpec), null, null, Set.of(flatSpec), Set.of(), null, true, acceptedFut);
        assertTrue(soleResolvedSource(acceptedFut.actionGet(), flatGlob).fileList().isTruncated());
        assertEquals("accepted sample must keep its breaker reservation without refunding and re-admitting", 0, negativeAdjustments.get());
        assertThat(acceptedRes.queryHeld(), greaterThan(0L));
        acceptedRes.close();
        assertEquals(0L, baseAcceptedBreaker.getUsed());
    }

    /**
     * {@link ResolutionDemand#FULL_LISTING} (spec present only in {@code specsRequiringUnboundedListing}) keeps
     * unbounded listing enumeration and warm unbounded-cache reuse without collecting eager per-file stats.
     */
    public void testFullListingDemandKeepsUnboundedListingAndDefersEagerStats() throws Exception {
        String flatGlob = "s3://bucket/fulllisting/*/*.csv";
        List<StorageEntry> flatFiles = new ArrayList<>();
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));
        for (int folder = 0; folder < 4; folder++) {
            for (int f = 0; f < 3; f++) {
                String path = String.format(Locale.ROOT, "s3://bucket/fulllisting/f%02d/part-%02d.csv", folder, f);
                flatFiles.add(entry(path, 100));
                schemas.put(path, schema);
            }
        }
        CountingStorageProvider countingProvider = new CountingStorageProvider(Map.of("s3://bucket/fulllisting/", flatFiles), schemas);
        AtomicInteger csvReads = new AtomicInteger();
        StubFormatReader csvReader = csvStatsStubReader(schemas, csvReads);
        CircuitBreaker wide = requestBreaker("1gb");
        DataSourceModule module = csvDataSourceModule(countingProvider, csvReader, wide, false);

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver resolver = new ExternalSourceResolver(
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                module,
                Settings.EMPTY,
                cacheService
            );
            ExternalSourceSpec spec = new ExternalSourceSpec(
                flatGlob,
                Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
            );

            // Cold unpaged FULL_LISTING lists all 12 files instead of the 1-file sample, while reading only the
            // anchor file's metadata and marking stats partial.
            PlainActionFuture<ExternalSourceResolution> coldFut = new PlainActionFuture<>();
            resolver.resolve(List.of(spec), null, null, Set.of(), Set.of(spec), Set.of(), null, false, coldFut);
            ExternalSourceResolution.ResolvedSource coldSrc = soleResolvedSource(coldFut.actionGet(), flatGlob);
            assertEquals(12, coldSrc.fileList().fileCount());
            assertFalse(coldSrc.fileList().isTruncated());
            assertEquals(Boolean.TRUE, coldSrc.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL));
            assertEquals("FULL_LISTING must not eagerly read every file's metadata", 1, csvReads.get());

            // Warm paged FULL_LISTING reuses the cached UNBOUNDED listing with 0 extra list calls and 0 extra reads,
            // and still leaves stats partial.
            int listsBeforeWarm = countingProvider.listCallCount.get();
            int readsBeforeWarm = csvReads.get();
            PlainActionFuture<ExternalSourceResolution> warmFut = new PlainActionFuture<>();
            resolver.resolve(List.of(spec), null, null, Set.of(), Set.of(spec), Set.of(), null, true, warmFut);
            ExternalSourceResolution.ResolvedSource warmSrc = soleResolvedSource(warmFut.actionGet(), flatGlob);
            assertEquals(12, warmSrc.fileList().fileCount());
            assertFalse(warmSrc.fileList().isTruncated());
            assertEquals(Boolean.TRUE, warmSrc.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL));
            assertEquals("warm FULL_LISTING must reuse cached UNBOUNDED listing", listsBeforeWarm, countingProvider.listCallCount.get());
            assertEquals("warm FULL_LISTING must not trigger eager metadata reads", readsBeforeWarm, csvReads.get());
        }
    }

    /**
     * Two Phase-1 bounding refinements for paged text {@code EAGER_STATS}:
     * (1) When an {@code UNBOUNDED} listing is already cached, Phase 1 backs off to
     * {@code ListingExtents#UNBOUNDED} so warm dataset-aggregate cache hits stay intact with zero
     * extra reads or list calls; (2) when {@code partition_types} or {@code TEMPLATE} partitioning is
     * configured, {@code listingExtentsFor} starts {@code UNBOUNDED} up front, avoiding a throwaway
     * sample while non-stats queries still keep the prefix bound.
     */
    public void testPagedCsvEagerStatsWarmUnboundedCacheAndPartitionConfigSkipSample() throws Exception {
        String flatGlob = "s3://bucket/warmflat/*/*.csv";
        List<StorageEntry> flatFiles = new ArrayList<>();
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));
        for (int folder = 0; folder < 4; folder++) {
            for (int f = 0; f < 3; f++) {
                String path = String.format(Locale.ROOT, "s3://bucket/warmflat/f%02d/part-%02d.csv", folder, f);
                flatFiles.add(entry(path, 100));
                schemas.put(path, schema);
            }
        }
        String coldGlob = "s3://bucket/coldflat/*/*.csv";
        List<StorageEntry> coldFiles = List.of(
            entry("s3://bucket/coldflat/f00/a.csv", 100),
            entry("s3://bucket/coldflat/f01/b.csv", 100),
            entry("s3://bucket/coldflat/f02/c.csv", 100)
        );
        for (StorageEntry e : coldFiles) {
            schemas.put(e.path().toString(), schema);
        }
        String typedGlob = "s3://bucket/typed/*/*.csv";
        List<StorageEntry> typedFiles = List.of(
            entry("s3://bucket/typed/p=1/a.csv", 100),
            entry("s3://bucket/typed/p=2/b.csv", 100),
            entry("s3://bucket/typed/p=3/c.csv", 100)
        );
        for (StorageEntry e : typedFiles) {
            schemas.put(e.path().toString(), schema);
        }
        String templateGlob = "s3://bucket/tmpl/*/*.csv";
        List<StorageEntry> templateFiles = List.of(
            entry("s3://bucket/tmpl/2024/a.csv", 100),
            entry("s3://bucket/tmpl/2025/b.csv", 100),
            entry("s3://bucket/tmpl/2026/c.csv", 100)
        );
        for (StorageEntry e : templateFiles) {
            schemas.put(e.path().toString(), schema);
        }

        CountingStorageProvider countingProvider = new CountingStorageProvider(
            Map.of(
                "s3://bucket/warmflat/",
                flatFiles,
                "s3://bucket/coldflat/",
                coldFiles,
                "s3://bucket/typed/",
                typedFiles,
                "s3://bucket/tmpl/",
                templateFiles
            ),
            schemas
        );
        AtomicInteger csvReads = new AtomicInteger();
        StubFormatReader csvReader = csvStatsStubReader(schemas, csvReads);
        CircuitBreaker wide = requestBreaker("1gb");
        DataSourceModule module = csvDataSourceModule(countingProvider, csvReader, wide, false);

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver resolver = new ExternalSourceResolver(
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                module,
                Settings.EMPTY,
                cacheService
            );

            // 1. Cold unpaged resolve populates the UNBOUNDED listing + dataset aggregate (12 files * 10 rows = 120).
            ExternalSourceSpec warmSpec = new ExternalSourceSpec(
                flatGlob,
                Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
            );
            PlainActionFuture<ExternalSourceResolution> coldFut = new PlainActionFuture<>();
            resolver.resolve(List.of(warmSpec), null, null, Set.of(warmSpec), Set.of(), null, false, coldFut);
            ExternalSourceResolution.ResolvedSource coldSrc = soleResolvedSource(coldFut.actionGet(), flatGlob);
            assertEquals(12, coldSrc.fileList().fileCount());
            assertEquals(120L, coldSrc.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            int listsBeforeWarm = countingProvider.listCallCount.get();
            int readsBeforeWarm = csvReads.get();

            // Warm paged EAGER_STATS must detect the cached UNBOUNDED listing, back off to UNBOUNDED,
            // and hit the cached dataset aggregate with 0 extra listObjects and 0 extra metadata reads.
            PlainActionFuture<ExternalSourceResolution> warmFut = new PlainActionFuture<>();
            resolver.resolve(List.of(warmSpec), null, null, Set.of(warmSpec), Set.of(), null, true, warmFut);
            ExternalSourceResolution.ResolvedSource warmSrc = soleResolvedSource(warmFut.actionGet(), flatGlob);
            assertEquals(12, warmSrc.fileList().fileCount());
            assertFalse(warmSrc.fileList().isTruncated());
            assertNull(warmSrc.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL));
            assertEquals(120L, warmSrc.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertEquals("warm UNBOUNDED backoff must issue 0 extra list calls", listsBeforeWarm, countingProvider.listCallCount.get());
            assertEquals("warm UNBOUNDED backoff must issue 0 extra metadata reads", readsBeforeWarm, csvReads.get());

            // Cold uncached dataset still bounds Phase 1 to partition_sample_size = 1.
            ExternalSourceSpec coldPagedSpec = new ExternalSourceSpec(
                coldGlob,
                Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1)
            );
            PlainActionFuture<ExternalSourceResolution> coldPagedFut = new PlainActionFuture<>();
            resolver.resolve(List.of(coldPagedSpec), null, null, Set.of(coldPagedSpec), Set.of(), null, true, coldPagedFut);
            ExternalSourceResolution.ResolvedSource coldPagedSrc = soleResolvedSource(coldPagedFut.actionGet(), coldGlob);
            assertEquals(1, coldPagedSrc.fileList().fileCount());
            assertTrue(coldPagedSrc.fileList().isTruncated());
        }

        // 2a. Explicit partition_types on a Hive-only dataset: EAGER_STATS skips the throwaway sample and lists fully (1 list call).
        ExternalSourceResolver noCacheResolver = newResolver(module);
        countingProvider.listCallCount.set(0);
        ExternalSourceSpec typedSpec = new ExternalSourceSpec(
            typedGlob,
            Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 1, "partition_types", "p:keyword")
        );
        PlainActionFuture<ExternalSourceResolution> typedFut = new PlainActionFuture<>();
        noCacheResolver.resolve(List.of(typedSpec), null, null, Set.of(typedSpec), Set.of(), null, true, typedFut);
        ExternalSourceResolution.ResolvedSource typedSrc = soleResolvedSource(typedFut.actionGet(), typedGlob);
        assertEquals(3, typedSrc.fileList().fileCount());
        assertFalse(typedSrc.fileList().isTruncated());
        assertNull(typedSrc.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL));
        assertEquals("Hive partition_types lists fully for EAGER_STATS without throwaway sample", 1, countingProvider.listCallCount.get());

        // 2b. Strategy.TEMPLATE also skips the throwaway sample (1 list call, UNBOUNDED) for EAGER_STATS.
        countingProvider.listCallCount.set(0);
        ExternalSourceSpec templateSpec = new ExternalSourceSpec(
            templateGlob,
            Map.of(
                "format",
                "csv",
                "schema_resolution",
                "first_file_wins",
                "partition_sample_size",
                1,
                "partition_detection",
                "template",
                "partition_path",
                "{year}"
            )
        );
        PlainActionFuture<ExternalSourceResolution> templateFut = new PlainActionFuture<>();
        noCacheResolver.resolve(List.of(templateSpec), null, null, Set.of(templateSpec), Set.of(), null, true, templateFut);
        ExternalSourceResolution.ResolvedSource templateSrc = soleResolvedSource(templateFut.actionGet(), templateGlob);
        assertEquals(3, templateSrc.fileList().fileCount());
        assertFalse(templateSrc.fileList().isTruncated());
        assertEquals("TEMPLATE partitioning must skip throwaway sample", 1, countingProvider.listCallCount.get());

        // 2c. Non-stats query with partition_types still keeps Phase 1 bounded to partition_sample_size.
        PlainActionFuture<ExternalSourceResolution> scanFut = new PlainActionFuture<>();
        noCacheResolver.resolve(List.of(typedSpec), null, null, Set.of(), Set.of(), null, true, scanFut);
        ExternalSourceResolution.ResolvedSource scanSrc = soleResolvedSource(scanFut.actionGet(), typedGlob);
        assertEquals(1, scanSrc.fileList().fileCount());
        assertTrue(scanSrc.fileList().isTruncated());
    }

    /**
     * Regression guard for the obslogs Hive COUNT(*) warm regression (#171158 + #171323):
     * an {@code EAGER_STATS} query on a Hive-partitioned dataset with more files than
     * {@code partition_sample_size} and {@code external_paged_reducers=true} must escalate
     * to a complete listing so stats are not marked partial and the dataset aggregate can fold.
     */
    public void testHiveStatsQueryListsFullyPastPartitionSample() throws Exception {
        String glob = "s3://bucket/obslogs/date=*/hour=*/*.csv";
        List<StorageEntry> files = List.of(
            entry("s3://bucket/obslogs/date=2025-01-01/hour=00/part-0.csv", 100),
            entry("s3://bucket/obslogs/date=2025-01-01/hour=01/part-0.csv", 100),
            entry("s3://bucket/obslogs/date=2025-01-01/hour=02/part-0.csv", 100),
            entry("s3://bucket/obslogs/date=2025-01-01/hour=03/part-0.csv", 100),
            entry("s3://bucket/obslogs/date=2025-01-01/hour=04/part-0.csv", 100)
        );
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        for (StorageEntry e : files) {
            schemas.put(e.path().toString(), schema);
        }
        CountingStorageProvider countingProvider = new CountingStorageProvider(Map.of("s3://bucket/obslogs/", files), schemas);
        AtomicInteger csvReads = new AtomicInteger();
        StubFormatReader csvReader = csvStatsStubReader(schemas, csvReads);
        DataSourceModule module = csvDataSourceModule(countingProvider, csvReader, requestBreaker("1gb"), false);

        Map<String, Object> hiveConfig = Map.of(
            "format",
            "csv",
            "schema_resolution",
            "first_file_wins",
            "partition_detection",
            "hive",
            "partition_sample_size",
            2
        );
        ExternalSourceSpec spec = new ExternalSourceSpec(glob, hiveConfig);
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver resolver = new ExternalSourceResolver(
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                module,
                Settings.EMPTY,
                cacheService
            );
            PlainActionFuture<ExternalSourceResolution> fut = new PlainActionFuture<>();
            resolver.resolve(List.of(spec), null, null, Set.of(spec), Set.of(), null, true, fut);
            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(fut.actionGet(), glob);
            assertEquals("EAGER_STATS on Hive dataset must list every file", files.size(), resolved.fileList().fileCount());
            assertFalse("EAGER_STATS on Hive dataset must not stay truncated", resolved.fileList().isTruncated());
            assertNotEquals(
                "EAGER_STATS on Hive dataset must not mark stats partial",
                Boolean.TRUE,
                resolved.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL)
            );
        }
    }

    /**
     * Cold vs warm cache parity for Hive-only paged {@code FULL_LISTING}:
     * heterogeneous datasets ({@code p=1,p=us} and {@code p=1,q=us}) must resolve the same
     * sample-derived schema cold and after an unpaged resolve warms the {@code UNBOUNDED} cache,
     * while clean homogeneous datasets ({@code p=1,p=2}) reuse the cached {@code UNBOUNDED} listing
     * with zero extra LISTs or metadata reads. {@code EAGER_STATS} lists fully on Hive instead of
     * keeping the sample bound. Also pins that {@code ROWS} and {@code SCHEMA_DISCOVERY} never enter
     * the sample listener / cache backoff.
     */
    public void testHiveColdVsWarmSchemaParityAndCleanCacheReuse() throws Exception {
        String typeHetGlob = "s3://bucket/het_type/*/*.csv";
        List<StorageEntry> typeHetFiles = List.of(
            entry("s3://bucket/het_type/p=1/a.csv", 100),
            entry("s3://bucket/het_type/p=us/b.csv", 100)
        );
        String keyHetGlob = "s3://bucket/het_key/*/*.csv";
        List<StorageEntry> keyHetFiles = List.of(entry("s3://bucket/het_key/p=1/a.csv", 100), entry("s3://bucket/het_key/q=us/b.csv", 100));
        String cleanGlob = "s3://bucket/clean_hive/*/*.csv";
        List<StorageEntry> cleanFiles = List.of(
            entry("s3://bucket/clean_hive/p=1/a.csv", 100),
            entry("s3://bucket/clean_hive/p=2/b.csv", 100)
        );
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        for (List<StorageEntry> group : List.of(typeHetFiles, keyHetFiles, cleanFiles)) {
            for (StorageEntry e : group) {
                schemas.put(e.path().toString(), schema);
            }
        }
        CountingStorageProvider countingProvider = new CountingStorageProvider(
            Map.of("s3://bucket/het_type/", typeHetFiles, "s3://bucket/het_key/", keyHetFiles, "s3://bucket/clean_hive/", cleanFiles),
            schemas
        );
        AtomicInteger csvReads = new AtomicInteger();
        StubFormatReader csvReader = csvStatsStubReader(schemas, csvReads);
        DataSourceModule module = csvDataSourceModule(countingProvider, csvReader, requestBreaker("1gb"), false);

        Map<String, Object> hiveConfig = Map.of(
            "format",
            "csv",
            "schema_resolution",
            "first_file_wins",
            "partition_detection",
            "hive",
            "partition_sample_size",
            1
        );

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver resolver = new ExternalSourceResolver(
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                module,
                Settings.EMPTY,
                cacheService
            );

            // 1. Heterogeneous types (p=1, p=us): FULL_LISTING keeps Hive sample bound; EAGER_STATS lists fully so warm aggregates fold.
            ExternalSourceSpec typeHetSpec = new ExternalSourceSpec(typeHetGlob, hiveConfig);
            PlainActionFuture<ExternalSourceResolution> coldTypeFut = new PlainActionFuture<>();
            newResolver(module).resolve(List.of(typeHetSpec), null, null, Set.of(), Set.of(typeHetSpec), Set.of(), null, true, coldTypeFut);
            ExternalSourceResolution.ResolvedSource coldType = soleResolvedSource(coldTypeFut.actionGet(), typeHetGlob);
            assertTrue(coldType.fileList().isTruncated());
            assertEquals(Map.of("p", DataType.INTEGER), coldType.fileList().partitionMetadata().partitionColumns());

            PlainActionFuture<ExternalSourceResolution> warmSeedTypeFut = new PlainActionFuture<>();
            resolver.resolve(List.of(typeHetSpec), null, null, Set.of(typeHetSpec), Set.of(), null, false, warmSeedTypeFut);
            assertEquals(
                Map.of("p", DataType.KEYWORD),
                soleResolvedSource(warmSeedTypeFut.actionGet(), typeHetGlob).fileList().partitionMetadata().partitionColumns()
            );

            PlainActionFuture<ExternalSourceResolution> warmTypeFut = new PlainActionFuture<>();
            resolver.resolve(List.of(typeHetSpec), null, null, Set.of(), Set.of(typeHetSpec), Set.of(), null, true, warmTypeFut);
            ExternalSourceResolution.ResolvedSource warmType = soleResolvedSource(warmTypeFut.actionGet(), typeHetGlob);
            assertTrue(warmType.fileList().isTruncated());
            assertEquals(Map.of("p", DataType.INTEGER), warmType.fileList().partitionMetadata().partitionColumns());

            // EAGER_STATS lists fully on Hive while preserving the sample-inferred schema even on a warm cache hit.
            PlainActionFuture<ExternalSourceResolution> eagerTypeFut = new PlainActionFuture<>();
            resolver.resolve(List.of(typeHetSpec), null, null, Set.of(typeHetSpec), Set.of(), null, true, eagerTypeFut);
            ExternalSourceResolution eagerTypeRes = eagerTypeFut.actionGet();
            ExternalSourceResolution.ResolvedSource eagerType = soleResolvedSource(eagerTypeRes, typeHetGlob);
            assertFalse(eagerType.fileList().isTruncated());
            assertEquals(Map.of("p", DataType.INTEGER), eagerType.fileList().partitionMetadata().partitionColumns());
            assertTrue(
                "warm type-mismatch overlay must warn: " + eagerTypeRes.warnings(),
                eagerTypeRes.warnings()
                    .stream()
                    .anyMatch(w -> w.contains("partition values outside the sampled paths do not fit the type the sample produced"))
            );

            // Cold EAGER_STATS on a fresh resolver must emit the same type-mismatch warning.
            PlainActionFuture<ExternalSourceResolution> coldEagerTypeFut = new PlainActionFuture<>();
            newResolver(module).resolve(List.of(typeHetSpec), null, null, Set.of(typeHetSpec), Set.of(), null, true, coldEagerTypeFut);
            ExternalSourceResolution coldEagerTypeRes = coldEagerTypeFut.actionGet();
            assertEquals(
                Map.of("p", DataType.INTEGER),
                soleResolvedSource(coldEagerTypeRes, typeHetGlob).fileList().partitionMetadata().partitionColumns()
            );
            assertTrue(
                "cold type-mismatch overlay must warn: " + coldEagerTypeRes.warnings(),
                coldEagerTypeRes.warnings()
                    .stream()
                    .anyMatch(w -> w.contains("partition values outside the sampled paths do not fit the type the sample produced"))
            );

            // 2. Heterogeneous keys (p=1, q=us): FULL_LISTING keeps Hive sample bound; EAGER_STATS lists fully and keeps p from sample.
            ExternalSourceSpec keyHetSpec = new ExternalSourceSpec(keyHetGlob, hiveConfig);
            PlainActionFuture<ExternalSourceResolution> coldKeyFut = new PlainActionFuture<>();
            newResolver(module).resolve(List.of(keyHetSpec), null, null, Set.of(), Set.of(keyHetSpec), Set.of(), null, true, coldKeyFut);
            ExternalSourceResolution.ResolvedSource coldKey = soleResolvedSource(coldKeyFut.actionGet(), keyHetGlob);
            assertTrue(coldKey.fileList().isTruncated());
            assertEquals(Map.of("p", DataType.INTEGER), coldKey.fileList().partitionMetadata().partitionColumns());

            PlainActionFuture<ExternalSourceResolution> warmSeedKeyFut = new PlainActionFuture<>();
            resolver.resolve(List.of(keyHetSpec), null, null, Set.of(keyHetSpec), Set.of(), null, false, warmSeedKeyFut);
            PartitionMetadata seededKeyMeta = soleResolvedSource(warmSeedKeyFut.actionGet(), keyHetGlob).fileList().partitionMetadata();
            assertTrue(seededKeyMeta == null || seededKeyMeta.isEmpty());

            PlainActionFuture<ExternalSourceResolution> warmKeyFut = new PlainActionFuture<>();
            resolver.resolve(List.of(keyHetSpec), null, null, Set.of(), Set.of(keyHetSpec), Set.of(), null, true, warmKeyFut);
            ExternalSourceResolution.ResolvedSource warmKey = soleResolvedSource(warmKeyFut.actionGet(), keyHetGlob);
            assertTrue(warmKey.fileList().isTruncated());
            assertEquals(Map.of("p", DataType.INTEGER), warmKey.fileList().partitionMetadata().partitionColumns());

            PlainActionFuture<ExternalSourceResolution> eagerKeyFut = new PlainActionFuture<>();
            resolver.resolve(List.of(keyHetSpec), null, null, Set.of(keyHetSpec), Set.of(), null, true, eagerKeyFut);
            ExternalSourceResolution eagerKeyRes = eagerKeyFut.actionGet();
            ExternalSourceResolution.ResolvedSource eagerKey = soleResolvedSource(eagerKeyRes, keyHetGlob);
            assertFalse(eagerKey.fileList().isTruncated());
            assertEquals(Map.of("p", DataType.INTEGER), eagerKey.fileList().partitionMetadata().partitionColumns());
            assertEquals(1, eagerKey.fileList().partitionMetadata().valuesAsMap(0).get("p"));
            assertNull(eagerKey.fileList().partitionMetadata().valuesAsMap(1).get("p"));
            assertTrue(
                "warm missing-key overlay must warn: " + eagerKeyRes.warnings(),
                eagerKeyRes.warnings().stream().anyMatch(w -> w.contains("files past the partition sample have no [p] key in their path"))
            );

            // Cold EAGER_STATS on a fresh resolver must emit the same missing-key warning.
            PlainActionFuture<ExternalSourceResolution> coldEagerKeyFut = new PlainActionFuture<>();
            newResolver(module).resolve(List.of(keyHetSpec), null, null, Set.of(keyHetSpec), Set.of(), null, true, coldEagerKeyFut);
            ExternalSourceResolution coldEagerKeyRes = coldEagerKeyFut.actionGet();
            assertEquals(
                Map.of("p", DataType.INTEGER),
                soleResolvedSource(coldEagerKeyRes, keyHetGlob).fileList().partitionMetadata().partitionColumns()
            );
            assertTrue(
                "cold missing-key overlay must warn: " + coldEagerKeyRes.warnings(),
                coldEagerKeyRes.warnings()
                    .stream()
                    .anyMatch(w -> w.contains("files past the partition sample have no [p] key in their path"))
            );

            // 3. Clean homogeneous dataset (p=1, p=2): warm paged FULL_LISTING reuses cached UNBOUNDED listing with 0 extra LISTs/reads.
            ExternalSourceSpec cleanSpec = new ExternalSourceSpec(cleanGlob, hiveConfig);
            PlainActionFuture<ExternalSourceResolution> cleanSeedFut = new PlainActionFuture<>();
            resolver.resolve(List.of(cleanSpec), null, null, Set.of(cleanSpec), Set.of(), null, false, cleanSeedFut);
            assertEquals(2, soleResolvedSource(cleanSeedFut.actionGet(), cleanGlob).fileList().fileCount());

            int listsBefore = countingProvider.listCallCount.get();
            int readsBefore = csvReads.get();
            PlainActionFuture<ExternalSourceResolution> cleanWarmFut = new PlainActionFuture<>();
            resolver.resolve(List.of(cleanSpec), null, null, Set.of(), Set.of(cleanSpec), Set.of(), null, true, cleanWarmFut);
            ExternalSourceResolution.ResolvedSource cleanWarm = soleResolvedSource(cleanWarmFut.actionGet(), cleanGlob);
            assertFalse(cleanWarm.fileList().isTruncated());
            assertEquals(2, cleanWarm.fileList().fileCount());
            assertEquals(Map.of("p", DataType.INTEGER), cleanWarm.fileList().partitionMetadata().partitionColumns());
            assertEquals(listsBefore, countingProvider.listCallCount.get());
            assertEquals(readsBefore, csvReads.get());

            // 4. ROWS and SCHEMA_DISCOVERY never hit the EAGER_STATS sample listener or cache backoff (even with AUTO + template).
            ExternalSourceSpec autoTmplSpec = new ExternalSourceSpec(
                typeHetGlob,
                Map.of(
                    "format",
                    "csv",
                    "schema_resolution",
                    "first_file_wins",
                    "partition_detection",
                    "auto",
                    "partition_path",
                    "{p}",
                    "partition_sample_size",
                    1
                )
            );
            PlainActionFuture<ExternalSourceResolution> rowsFut = new PlainActionFuture<>();
            resolver.resolve(List.of(autoTmplSpec), null, null, Set.of(), Set.of(), null, true, rowsFut);
            ExternalSourceResolution.ResolvedSource rowsSrc = soleResolvedSource(rowsFut.actionGet(), typeHetGlob);
            assertEquals(1, rowsSrc.fileList().fileCount());
            assertTrue(rowsSrc.fileList().isTruncated());

            PlainActionFuture<ExternalSourceResolution> discFut = new PlainActionFuture<>();
            resolver.resolve(List.of(autoTmplSpec), null, null, Set.of(), Set.of(autoTmplSpec), null, true, discFut);
            ExternalSourceResolution.ResolvedSource discSrc = soleResolvedSource(discFut.actionGet(), typeHetGlob);
            assertEquals(1, discSrc.fileList().fileCount());
            assertTrue(discSrc.fileList().isTruncated());

            // 5. Constrained breaker on rejected warm cache candidate: must neither trip the breaker nor double-charge.
            // Measure cold bounded peak & retained charge on typeHetSpec (sample size 1, full cached listing has 2 entries).
            CircuitBreaker coldBase = requestBreaker("1gb");
            AtomicLong coldPeak = new AtomicLong();
            CircuitBreaker coldBreaker = trackingBreaker(coldBase, coldPeak, new AtomicInteger());
            ExternalSourceResolver coldTracked = newResolver(csvDataSourceModule(countingProvider, csvReader, coldBreaker, false));
            ExternalPlanningReservation coldRes = bindPlanning(
                coldTracked,
                new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER),
                coldBreaker
            );
            long coldRetained;
            try {
                PlainActionFuture<ExternalSourceResolution> f = new PlainActionFuture<>();
                coldTracked.resolve(List.of(typeHetSpec), null, null, Set.of(), Set.of(typeHetSpec), Set.of(), null, true, f);
                ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(f.actionGet(), typeHetGlob);
                assertTrue(resolved.fileList().isTruncated());
                assertEquals(Map.of("p", DataType.INTEGER), resolved.fileList().partitionMetadata().partitionColumns());
                coldRetained = coldRes.queryHeld();
                assertTrue("cold bounded resolution must reserve bytes", coldRetained > 0);
            } finally {
                coldRes.close();
            }
            assertEquals(0, coldBase.getUsed());

            // Cap the warm breaker at exactly the cold peak (smaller than charging the 2-entry UNBOUNDED cache candidate + fallback).
            CircuitBreaker warmBase = requestBreaker(coldPeak.get() + "b");
            AtomicLong warmPeak = new AtomicLong();
            CircuitBreaker warmBreaker = trackingBreaker(warmBase, warmPeak, new AtomicInteger());
            ExternalSourceResolver warmTracked = new ExternalSourceResolver(
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                csvDataSourceModule(countingProvider, csvReader, warmBreaker, false),
                Settings.EMPTY,
                cacheService
            );
            ExternalPlanningReservation warmRes = bindPlanning(
                warmTracked,
                new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER),
                warmBreaker
            );
            try {
                PlainActionFuture<ExternalSourceResolution> f = new PlainActionFuture<>();
                warmTracked.resolve(List.of(typeHetSpec), null, null, Set.of(), Set.of(typeHetSpec), Set.of(), null, true, f);
                ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(f.actionGet(), typeHetGlob);
                assertTrue(resolved.fileList().isTruncated());
                assertEquals(Map.of("p", DataType.INTEGER), resolved.fileList().partitionMetadata().partitionColumns());
                assertEquals("rejected warm candidate must retain exact cold bounded charge", coldRetained, warmRes.queryHeld());
                assertTrue("warm rejected candidate must not exceed cold peak", warmPeak.get() <= coldPeak.get());
            } finally {
                warmRes.close();
            }
            assertEquals(0, warmBase.getUsed());

            // Accepted warm hit adopts warmRun continuously with 0 extra LISTs/reads and releases cleanly on close.
            CircuitBreaker acceptBase = requestBreaker("1gb");
            ExternalSourceResolver acceptTracked = new ExternalSourceResolver(
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                csvDataSourceModule(countingProvider, csvReader, acceptBase, false),
                Settings.EMPTY,
                cacheService
            );
            ExternalPlanningReservation acceptRes = bindPlanning(
                acceptTracked,
                new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER),
                acceptBase
            );
            int acceptListsBefore = countingProvider.listCallCount.get();
            int acceptReadsBefore = csvReads.get();
            try {
                PlainActionFuture<ExternalSourceResolution> f = new PlainActionFuture<>();
                acceptTracked.resolve(List.of(cleanSpec), null, null, Set.of(), Set.of(cleanSpec), Set.of(), null, true, f);
                ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(f.actionGet(), cleanGlob);
                assertFalse(resolved.fileList().isTruncated());
                assertEquals(2, resolved.fileList().fileCount());
                assertEquals(acceptListsBefore, countingProvider.listCallCount.get());
                assertEquals(acceptReadsBefore, csvReads.get());
                assertTrue("accepted warm hit must adopt reservation bytes", acceptRes.queryHeld() > 0);
            } finally {
                acceptRes.close();
            }
            assertEquals(0, acceptBase.getUsed());

            // Tight breaker must trip during warm-cache validation reservation before allocating the sample.
            CircuitBreaker tightBase = requestBreaker("100b");
            ExternalSourceResolver tightTracked = new ExternalSourceResolver(
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                csvDataSourceModule(countingProvider, csvReader, tightBase, false),
                Settings.EMPTY,
                cacheService
            );
            ExternalPlanningReservation tightRes = bindPlanning(
                tightTracked,
                new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER),
                tightBase
            );
            try {
                PlainActionFuture<ExternalSourceResolution> f = new PlainActionFuture<>();
                tightTracked.resolve(List.of(cleanSpec), null, null, Set.of(), Set.of(cleanSpec), Set.of(), null, true, f);
                expectThrows(CircuitBreakingException.class, f::actionGet);
                assertEquals(0, tightRes.queryHeld());
            } finally {
                tightRes.close();
            }
            assertEquals(0, tightBase.getUsed());

            // 6. Invalidation between validation and adoption must return null with zero charge and no UNBOUNDED LIST.
            DatasetListingService listingSvc = new DatasetListingService(Settings.EMPTY, cacheService, () -> 10_000, null, null);
            ListingCacheKey cleanKey = DatasetListingService.listingCacheKey(
                cleanGlob,
                StoragePath.of(cleanGlob),
                "",
                "",
                null,
                hiveConfig,
                ListingExtents.UNBOUNDED,
                null
            );
            AtomicBoolean predicateFired = new AtomicBoolean();
            AtomicLong raceCharged = new AtomicLong();
            List<ListingCacheKey> raceUsed = new ArrayList<>();
            FileList raceResult = listingSvc.cachedUnboundedListingIfMatching(
                cleanGlob,
                StoragePath.of(cleanGlob),
                countingProvider,
                "",
                "",
                null,
                hiveConfig,
                null,
                candidate -> {
                    predicateFired.set(true);
                    cacheService.invalidateListings(List.of(cleanKey));
                    return true;
                },
                raceCharged::addAndGet,
                raceUsed::add
            );
            assertTrue("validation predicate must observe the resident cached entry", predicateFired.get());
            assertNull("invalidated entry between validation and adoption must miss", raceResult);
            assertEquals("invalidated entry must not charge planning memory", 0L, raceCharged.get());
            assertTrue("invalidated entry must not be recorded in usedListings", raceUsed.isEmpty());

            int postInvalidLists = countingProvider.listCallCount.get();
            PlainActionFuture<ExternalSourceResolution> postInvalidFut = new PlainActionFuture<>();
            resolver.resolve(List.of(cleanSpec), null, null, Set.of(), Set.of(cleanSpec), Set.of(), null, true, postInvalidFut);
            ExternalSourceResolution.ResolvedSource postInvalidSrc = soleResolvedSource(postInvalidFut.actionGet(), cleanGlob);
            assertTrue("miss after invalidation must fall back to bounded listing", postInvalidSrc.fileList().isTruncated());
            assertEquals(1, postInvalidSrc.fileList().fileCount());
            assertEquals(postInvalidLists + 1, countingProvider.listCallCount.get());
        }
    }

    /**
     * Verifies the narrow Phase-1 lift for {@code EAGER_STATS} with {@code external_paged_reducers}:
     * fully-declared, fixed-depth {@link PartitionConfig.Strategy#TEMPLATE} datasets with provably
     * non-empty directory segments, unique surfaced placeholders, and exact aligned template
     * literals stay bounded to {@code partition_sample_size} (1 LIST, no {@code UNBOUNDED} re-list,
     * partial stats). Bare {@code *}, {@code {a,}}, empty {@code //}, {@code **}, braces with
     * {@code /}, unaligned template literals, repeated placeholders, undeclared columns, and
     * null/empty/mismatched post-sample metadata all fall back to {@code UNBOUNDED}.
     */
    public void testPagedEagerStatsFullyDeclaredFixedDepthTemplate() throws Exception {
        String fixedGlob = "s3://bucket/decltmpl/????/??/*.csv";
        String bareStarGlob = "s3://bucket/decltmpl/*/*/*.csv";
        String emptyAltBraceGlob = "s3://bucket/decltmpl/{a,}/??/*.csv";
        String emptySlashGlob = "s3://bucket/decltmpl/????//*.csv";
        String prefixStarGlob = "s3://bucket/decltmpl/y-*/m-*/*.csv";
        String globstarGlob = "s3://bucket/decltmpl/" + "**/*.csv";
        String braceMixedDepthGlob = "s3://bucket/decltmpl/{2024,2024/01}/*.csv";
        String braceFixedDepthGlob = "s3://bucket/decltmpl/{2024,2025}/{01,02}/*.csv";
        String braceNestedGlob = "s3://bucket/decltmpl/{2024/{01,02},2025}/*.csv";
        String braceUnterminatedGlob = "s3://bucket/decltmpl/{2024,2025/*.csv";
        String commaGlob = "s3://bucket/decltmpl/2024/*/*.csv,s3://bucket/decltmpl/2025/*/*.csv";
        String folderPath = "s3://bucket/decltmpl/";
        String wildcardLiteralGlob = "s3://bucket/lit/????/*/*.csv";
        String alignedLiteralGlob = "s3://bucket/lit/????/wanted/*.csv";

        Map<String, Object> fullDeclared = Map.of(
            "format",
            "csv",
            "schema_resolution",
            "first_file_wins",
            "partition_sample_size",
            2,
            "partition_detection",
            "template",
            "partition_path",
            "{year}/{month}",
            "partition_types",
            "year:integer,month:integer"
        );
        Map<String, Object> partialDeclared = Map.of(
            "format",
            "csv",
            "schema_resolution",
            "first_file_wins",
            "partition_sample_size",
            2,
            "partition_detection",
            "template",
            "partition_path",
            "{year}/{month}",
            "partition_types",
            "year:integer"
        );
        Map<String, Object> literalTemplate = Map.of(
            "format",
            "csv",
            "schema_resolution",
            "first_file_wins",
            "partition_sample_size",
            1,
            "partition_detection",
            "template",
            "partition_path",
            "{year}/wanted",
            "partition_types",
            "year:integer"
        );
        Map<String, Object> repeatedPlaceholder = Map.of(
            "format",
            "csv",
            "schema_resolution",
            "first_file_wins",
            "partition_sample_size",
            1,
            "partition_detection",
            "template",
            "partition_path",
            "{year}/{year}",
            "partition_types",
            "year:integer"
        );

        // Helper predicate checks (AST non-empty proof, literal alignment, unique placeholders, reserved names).
        assertTrue(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(fixedGlob, fullDeclared));
        assertTrue(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(braceFixedDepthGlob, fullDeclared));
        assertTrue(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(prefixStarGlob, fullDeclared));
        assertTrue(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(alignedLiteralGlob, literalTemplate));
        assertFalse(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(bareStarGlob, fullDeclared));
        assertFalse(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(emptyAltBraceGlob, fullDeclared));
        assertFalse(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(emptySlashGlob, fullDeclared));
        assertFalse(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(wildcardLiteralGlob, literalTemplate));
        assertFalse(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(fixedGlob, repeatedPlaceholder));
        assertFalse(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(fixedGlob, partialDeclared));
        assertFalse(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(globstarGlob, fullDeclared));
        assertFalse(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(braceMixedDepthGlob, fullDeclared));
        assertFalse(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(braceNestedGlob, fullDeclared));
        assertFalse(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(braceUnterminatedGlob, fullDeclared));
        assertFalse(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(commaGlob, fullDeclared));
        assertFalse(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(folderPath, fullDeclared));
        assertFalse(
            ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(
                fixedGlob,
                Map.of("partition_detection", "auto", "partition_path", "{year}/{month}", "partition_types", "year:integer,month:integer")
            )
        );
        assertFalse(
            ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(
                fixedGlob,
                Map.of("partition_detection", "hive", "partition_types", "year:integer,month:integer")
            )
        );
        assertFalse(
            ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(
                fixedGlob,
                Map.of("partition_detection", "template", "partition_path", "literal_only", "partition_types", "year:integer")
            )
        );
        // Reserved placeholder name must match after ReservedPartitionNames.surface().
        assertTrue(
            ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(
                "s3://bucket/decltmpl/????/*.csv",
                Map.of(
                    "partition_detection",
                    "template",
                    "partition_path",
                    "{_index}",
                    "partition_types",
                    ReservedPartitionNames.surface("_index") + ":keyword"
                )
            )
        );
        assertFalse(
            ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(
                "s3://bucket/decltmpl/????/*.csv",
                Map.of("partition_detection", "template", "partition_path", "{_index}", "partition_types", "other:keyword")
            )
        );

        // Post-sample defense-in-depth requires exact expected surfaced column names and declared types.
        PartitionMetadata exactMeta = PartitionMetadata.columnar(
            Map.of("year", DataType.INTEGER, "month", DataType.INTEGER),
            new Object[][] { new Object[] { 2024 }, new Object[] { 1 } },
            1
        );
        PartitionMetadata missingMeta = PartitionMetadata.columnar(
            Map.of("year", DataType.INTEGER),
            new Object[][] { new Object[] { 2024 } },
            1
        );
        PartitionMetadata wrongTypeMeta = PartitionMetadata.columnar(
            Map.of("year", DataType.INTEGER, "month", DataType.KEYWORD),
            new Object[][] { new Object[] { 2024 }, new Object[] { "01" } },
            1
        );
        PartitionMetadata extraMeta = PartitionMetadata.columnar(
            Map.of("year", DataType.INTEGER, "month", DataType.INTEGER, "extra", DataType.KEYWORD),
            new Object[][] { new Object[] { 2024 }, new Object[] { 1 }, new Object[] { "v" } },
            1
        );
        assertTrue(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(fixedGlob, fullDeclared, exactMeta));
        assertFalse(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(fixedGlob, fullDeclared, null));
        assertFalse(
            ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(fixedGlob, fullDeclared, PartitionMetadata.EMPTY)
        );
        assertFalse(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(fixedGlob, fullDeclared, missingMeta));
        assertFalse(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(fixedGlob, fullDeclared, wrongTypeMeta));
        assertFalse(ExternalSourceResolver.templatePartitionSchemaFixedWithoutFullListing(fixedGlob, fullDeclared, extraMeta));

        // 6 valid fixed-depth files = 3 * partition_sample_size (2).
        List<StorageEntry> files = List.of(
            entry("s3://bucket/decltmpl/2024/01/a.csv", 100),
            entry("s3://bucket/decltmpl/2024/02/b.csv", 100),
            entry("s3://bucket/decltmpl/2024/03/c.csv", 100),
            entry("s3://bucket/decltmpl/2025/01/d.csv", 100),
            entry("s3://bucket/decltmpl/2025/02/e.csv", 100),
            entry("s3://bucket/decltmpl/2025/03/f.csv", 100)
        );
        // Bare '*' dataset hides an empty segment path beyond the sample; eager detect must drop columns.
        List<StorageEntry> bareStarFiles = List.of(
            entry("s3://bucket/bare/2024/01/a.csv", 100),
            entry("s3://bucket/bare/2025//b.csv", 100)
        );
        // Prefixed-star dataset guarantees non-empty directory segments.
        List<StorageEntry> prefixStarFiles = List.of(
            entry("s3://bucket/pfx/y-2024/m-01/a.csv", 100),
            entry("s3://bucket/pfx/y-2024/m-02/b.csv", 100),
            entry("s3://bucket/pfx/y-2025/m-01/c.csv", 100)
        );
        // Brace fixed-depth dataset guarantees non-empty directory segments.
        List<StorageEntry> braceFiles = List.of(
            entry("s3://bucket/br/2024/01/a.csv", 100),
            entry("s3://bucket/br/2024/02/b.csv", 100),
            entry("s3://bucket/br/2025/01/c.csv", 100)
        );
        // Wildcard literal dataset hides a non-matching literal directory beyond the sample.
        List<StorageEntry> litFiles = List.of(
            entry("s3://bucket/lit/2024/wanted/a.csv", 100),
            entry("s3://bucket/lit/2025/other/b.csv", 100)
        );
        // Aligned literal dataset only matches directories named "wanted".
        List<StorageEntry> alignedLitFiles = List.of(
            entry("s3://bucket/alit/2024/wanted/a.csv", 100),
            entry("s3://bucket/alit/2025/wanted/b.csv", 100),
            entry("s3://bucket/alit/2026/wanted/c.csv", 100)
        );
        // Repeated placeholder dataset hides unequal bindings beyond the sample.
        List<StorageEntry> repFiles = List.of(entry("s3://bucket/rep/2024/2024/a.csv", 100), entry("s3://bucket/rep/2024/2025/b.csv", 100));

        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        for (List<StorageEntry> group : List.of(files, bareStarFiles, prefixStarFiles, braceFiles, litFiles, alignedLitFiles, repFiles)) {
            for (StorageEntry e : group) {
                schemas.put(e.path().toString(), schema);
            }
        }

        CountingStorageProvider countingProvider = new CountingStorageProvider(
            Map.of(
                "s3://bucket/decltmpl/",
                files,
                "s3://bucket/bare/",
                bareStarFiles,
                "s3://bucket/pfx/",
                prefixStarFiles,
                "s3://bucket/br/",
                braceFiles,
                "s3://bucket/lit/",
                litFiles,
                "s3://bucket/alit/",
                alignedLitFiles,
                "s3://bucket/rep/",
                repFiles
            ),
            schemas
        );
        AtomicInteger csvReads = new AtomicInteger();
        StubFormatReader csvReader = csvStatsStubReader(schemas, csvReads);
        CircuitBreaker wide = requestBreaker("1gb");
        DataSourceModule module = csvDataSourceModule(countingProvider, csvReader, wide, false);

        // 1. Fully declared, fixed-depth non-empty TEMPLATE with 3x sample files -> 1 bounded LIST, truncated, partial stats.
        ExternalSourceResolver noCacheResolver = newResolver(module);
        countingProvider.listCallCount.set(0);
        ExternalSourceSpec fullSpec = new ExternalSourceSpec(fixedGlob, fullDeclared);
        PlainActionFuture<ExternalSourceResolution> fullFut = new PlainActionFuture<>();
        noCacheResolver.resolve(List.of(fullSpec), null, null, Set.of(fullSpec), Set.of(), null, true, fullFut);
        ExternalSourceResolution.ResolvedSource fullSrc = soleResolvedSource(fullFut.actionGet(), fixedGlob);
        assertEquals("must perform exactly 1 bounded LIST without UNBOUNDED re-list", 1, countingProvider.listCallCount.get());
        assertEquals(2, fullSrc.fileList().fileCount());
        assertTrue(fullSrc.fileList().isTruncated());
        assertEquals(Boolean.TRUE, fullSrc.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL));
        assertEquals(
            Map.of("year", DataType.INTEGER, "month", DataType.INTEGER),
            fullSrc.fileList().partitionMetadata().partitionColumns()
        );

        // 1b. Prefixed star (y-*/m-*) stays bounded (provably non-empty).
        Map<String, Object> kwDeclared = new HashMap<>(fullDeclared);
        kwDeclared.put("partition_types", "year:keyword,month:keyword");
        kwDeclared.put("partition_sample_size", 1);
        countingProvider.listCallCount.set(0);
        ExternalSourceSpec pfxSpec = new ExternalSourceSpec("s3://bucket/pfx/y-*/m-*/*.csv", kwDeclared);
        PlainActionFuture<ExternalSourceResolution> pfxFut = new PlainActionFuture<>();
        noCacheResolver.resolve(List.of(pfxSpec), null, null, Set.of(pfxSpec), Set.of(), null, true, pfxFut);
        ExternalSourceResolution.ResolvedSource pfxSrc = soleResolvedSource(pfxFut.actionGet(), "s3://bucket/pfx/y-*/m-*/*.csv");
        assertEquals(1, countingProvider.listCallCount.get());
        assertEquals(1, pfxSrc.fileList().fileCount());
        assertTrue(pfxSrc.fileList().isTruncated());

        // 1c. Fixed-depth braces ({2024,2025}/{01,02}) stay bounded (provably non-empty).
        Map<String, Object> braceDeclared = new HashMap<>(fullDeclared);
        braceDeclared.put("partition_sample_size", 1);
        countingProvider.listCallCount.set(0);
        ExternalSourceSpec braceSpec = new ExternalSourceSpec("s3://bucket/br/{2024,2025}/{01,02}/*.csv", braceDeclared);
        PlainActionFuture<ExternalSourceResolution> braceFut = new PlainActionFuture<>();
        noCacheResolver.resolve(List.of(braceSpec), null, null, Set.of(braceSpec), Set.of(), null, true, braceFut);
        ExternalSourceResolution.ResolvedSource braceSrc = soleResolvedSource(
            braceFut.actionGet(),
            "s3://bucket/br/{2024,2025}/{01,02}/*.csv"
        );
        assertEquals(1, countingProvider.listCallCount.get());
        assertEquals(1, braceSrc.fileList().fileCount());
        assertTrue(braceSrc.fileList().isTruncated());

        // 1d. Aligned template literal ({year}/wanted with ????/wanted/*.csv) stays bounded.
        countingProvider.listCallCount.set(0);
        ExternalSourceSpec alignedSpec = new ExternalSourceSpec("s3://bucket/alit/????/wanted/*.csv", literalTemplate);
        PlainActionFuture<ExternalSourceResolution> alignedFut = new PlainActionFuture<>();
        noCacheResolver.resolve(List.of(alignedSpec), null, null, Set.of(alignedSpec), Set.of(), null, true, alignedFut);
        ExternalSourceResolution.ResolvedSource alignedSrc = soleResolvedSource(
            alignedFut.actionGet(),
            "s3://bucket/alit/????/wanted/*.csv"
        );
        assertEquals(1, countingProvider.listCallCount.get());
        assertEquals(1, alignedSrc.fileList().fileCount());
        assertTrue(alignedSrc.fileList().isTruncated());
        assertEquals(Map.of("year", DataType.INTEGER), alignedSrc.fileList().partitionMetadata().partitionColumns());

        // 2. Cold vs eager: bare '*' hides an empty segment (p/2025//b.csv); must stay UNBOUNDED and drop columns.
        Map<String, Object> bareDeclared = new HashMap<>(fullDeclared);
        bareDeclared.put("partition_sample_size", 1);
        countingProvider.listCallCount.set(0);
        ExternalSourceSpec bareSpec = new ExternalSourceSpec("s3://bucket/bare/*/*/*.csv", bareDeclared);
        PlainActionFuture<ExternalSourceResolution> bareFut = new PlainActionFuture<>();
        noCacheResolver.resolve(List.of(bareSpec), null, null, Set.of(bareSpec), Set.of(), null, true, bareFut);
        ExternalSourceResolution.ResolvedSource bareSrc = soleResolvedSource(bareFut.actionGet(), "s3://bucket/bare/*/*/*.csv");
        assertEquals(1, countingProvider.listCallCount.get());
        assertEquals(2, bareSrc.fileList().fileCount());
        assertFalse(bareSrc.fileList().isTruncated());
        assertNull(bareSrc.fileList().partitionMetadata());

        // 3. Cold vs eager: wildcard literal ({year}/wanted with ????/*/*.csv) hides p/2025/other/b.csv; must stay UNBOUNDED.
        countingProvider.listCallCount.set(0);
        ExternalSourceSpec litSpec = new ExternalSourceSpec(wildcardLiteralGlob, literalTemplate);
        PlainActionFuture<ExternalSourceResolution> litFut = new PlainActionFuture<>();
        noCacheResolver.resolve(List.of(litSpec), null, null, Set.of(litSpec), Set.of(), null, true, litFut);
        ExternalSourceResolution.ResolvedSource litSrc = soleResolvedSource(litFut.actionGet(), wildcardLiteralGlob);
        assertEquals(1, countingProvider.listCallCount.get());
        assertEquals(2, litSrc.fileList().fileCount());
        assertFalse(litSrc.fileList().isTruncated());
        assertNull(litSrc.fileList().partitionMetadata());

        // 4. Cold vs eager: repeated placeholder ({year}/{year}) hides unequal binding; must stay UNBOUNDED.
        countingProvider.listCallCount.set(0);
        ExternalSourceSpec repSpec = new ExternalSourceSpec("s3://bucket/rep/????/????/*.csv", repeatedPlaceholder);
        PlainActionFuture<ExternalSourceResolution> repFut = new PlainActionFuture<>();
        noCacheResolver.resolve(List.of(repSpec), null, null, Set.of(repSpec), Set.of(), null, true, repFut);
        ExternalSourceResolution.ResolvedSource repSrc = soleResolvedSource(repFut.actionGet(), "s3://bucket/rep/????/????/*.csv");
        assertEquals(1, countingProvider.listCallCount.get());
        assertEquals(2, repSrc.fileList().fileCount());
        assertFalse(repSrc.fileList().isTruncated());
        assertNull(repSrc.fileList().partitionMetadata());

        // 5. Undeclared month -> falls back to UNBOUNDED (1 full LIST, complete).
        countingProvider.listCallCount.set(0);
        ExternalSourceSpec partialSpec = new ExternalSourceSpec(fixedGlob, partialDeclared);
        PlainActionFuture<ExternalSourceResolution> partialFut = new PlainActionFuture<>();
        noCacheResolver.resolve(List.of(partialSpec), null, null, Set.of(partialSpec), Set.of(), null, true, partialFut);
        ExternalSourceResolution.ResolvedSource partialSrc = soleResolvedSource(partialFut.actionGet(), fixedGlob);
        assertEquals(1, countingProvider.listCallCount.get());
        assertEquals(6, partialSrc.fileList().fileCount());
        assertFalse(partialSrc.fileList().isTruncated());

        // 6. Globstar ** -> falls back to UNBOUNDED (depth guard).
        countingProvider.listCallCount.set(0);
        ExternalSourceSpec globstarSpec = new ExternalSourceSpec(globstarGlob, fullDeclared);
        PlainActionFuture<ExternalSourceResolution> globstarFut = new PlainActionFuture<>();
        noCacheResolver.resolve(List.of(globstarSpec), null, null, Set.of(globstarSpec), Set.of(), null, true, globstarFut);
        ExternalSourceResolution.ResolvedSource globstarSrc = soleResolvedSource(globstarFut.actionGet(), globstarGlob);
        assertEquals(1, countingProvider.listCallCount.get());
        assertEquals(6, globstarSrc.fileList().fileCount());
        assertFalse(globstarSrc.fileList().isTruncated());

        // 7. <= partition_sample_size files -> complete listing, stats not marked partial.
        Map<String, Object> largeSampleConfig = new HashMap<>(fullDeclared);
        largeSampleConfig.put("partition_sample_size", 10);
        ExternalSourceSpec smallDatasetSpec = new ExternalSourceSpec(fixedGlob, largeSampleConfig);
        PlainActionFuture<ExternalSourceResolution> smallFut = new PlainActionFuture<>();
        noCacheResolver.resolve(List.of(smallDatasetSpec), null, null, Set.of(smallDatasetSpec), Set.of(), null, true, smallFut);
        ExternalSourceResolution.ResolvedSource smallSrc = soleResolvedSource(smallFut.actionGet(), fixedGlob);
        assertEquals(6, smallSrc.fileList().fileCount());
        assertFalse(smallSrc.fileList().isTruncated());
        assertNull(smallSrc.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL));

        // 8. Warm cached complete unbounded listing -> backoff to UNBOUNDED is still taken (0 extra LISTs / reads).
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver cachedResolver = new ExternalSourceResolver(
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                module,
                Settings.EMPTY,
                cacheService
            );
            PlainActionFuture<ExternalSourceResolution> coldFut = new PlainActionFuture<>();
            cachedResolver.resolve(List.of(fullSpec), null, null, Set.of(fullSpec), Set.of(), null, false, coldFut);
            ExternalSourceResolution.ResolvedSource coldSrc = soleResolvedSource(coldFut.actionGet(), fixedGlob);
            assertEquals(6, coldSrc.fileList().fileCount());
            assertFalse(coldSrc.fileList().isTruncated());

            int listsBeforeWarm = countingProvider.listCallCount.get();
            int readsBeforeWarm = csvReads.get();
            PlainActionFuture<ExternalSourceResolution> warmFut = new PlainActionFuture<>();
            cachedResolver.resolve(List.of(fullSpec), null, null, Set.of(fullSpec), Set.of(), null, true, warmFut);
            ExternalSourceResolution.ResolvedSource warmSrc = soleResolvedSource(warmFut.actionGet(), fixedGlob);
            assertEquals(6, warmSrc.fileList().fileCount());
            assertFalse(warmSrc.fileList().isTruncated());
            assertNull(warmSrc.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL));
            assertEquals(listsBeforeWarm, countingProvider.listCallCount.get());
            assertEquals(readsBeforeWarm, csvReads.get());
        }
    }

    private ExternalSourceResolver newResolver(DataSourceModule module) {
        return new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module, Settings.EMPTY, null);
    }

    private static CircuitBreaker trackingBreaker(CircuitBreaker delegate, AtomicLong peakUsed, AtomicInteger negativeAdjustments) {
        return new CircuitBreaker() {
            @Override
            public void circuitBreak(String fieldName, long bytesNeeded) {
                delegate.circuitBreak(fieldName, bytesNeeded);
            }

            @Override
            public void addEstimateBytesAndMaybeBreak(long bytes, String label) throws CircuitBreakingException {
                delegate.addEstimateBytesAndMaybeBreak(bytes, label);
                peakUsed.accumulateAndGet(delegate.getUsed(), Math::max);
            }

            @Override
            public void addWithoutBreaking(long bytes) {
                if (bytes < 0) {
                    negativeAdjustments.incrementAndGet();
                }
                delegate.addWithoutBreaking(bytes);
                peakUsed.accumulateAndGet(delegate.getUsed(), Math::max);
            }

            @Override
            public void addWithoutBreaking(long bytes, String label) {
                if (bytes < 0) {
                    negativeAdjustments.incrementAndGet();
                }
                delegate.addWithoutBreaking(bytes, label);
                peakUsed.accumulateAndGet(delegate.getUsed(), Math::max);
            }

            @Override
            public long getUsed() {
                return delegate.getUsed();
            }

            @Override
            public long getLimit() {
                return delegate.getLimit();
            }

            @Override
            public double getOverhead() {
                return delegate.getOverhead();
            }

            @Override
            public long getTrippedCount() {
                return delegate.getTrippedCount();
            }

            @Override
            public String getName() {
                return delegate.getName();
            }

            @Override
            public Durability getDurability() {
                return delegate.getDurability();
            }

            @Override
            public void setLimitAndOverhead(long limit, double overhead) {
                delegate.setLimitAndOverhead(limit, overhead);
            }
        };
    }

    private StubFormatReader csvStatsStubReader(Map<String, List<DatasetField>> schemas, AtomicInteger csvReads) {
        SourceStatistics csvStats = new SourceStatistics() {
            @Override
            public OptionalLong rowCount() {
                return OptionalLong.of(10L);
            }

            @Override
            public OptionalLong sizeInBytes() {
                return OptionalLong.of(100L);
            }

            @Override
            public Optional<Map<String, ColumnStatistics>> columnStatistics() {
                return Optional.empty();
            }
        };
        return new StubFormatReader(schemas) {
            @Override
            public SourceMetadata metadata(StorageObject object) {
                csvReads.incrementAndGet();
                return new SimpleSourceMetadata(schemas.get(object.path().toString()), "csv", object.path().toString(), csvStats, null);
            }

            @Override
            public String formatName() {
                return "csv";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".csv");
            }
        };
    }

    private DataSourceModule csvDataSourceModule(
        StorageProvider storageProvider,
        FormatReader csvReader,
        CircuitBreaker breaker,
        boolean withGzip
    ) {
        BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of("csv", ".csv"));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", stubStorageProviderFactory(storageProvider));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of("csv", (s, bf) -> csvReader);
            }

            @Override
            public List<DecompressionCodec> decompressionCodecs(Settings settings) {
                if (withGzip == false) {
                    return List.of();
                }
                return List.of(new DecompressionCodec() {
                    @Override
                    public String name() {
                        return "gzip";
                    }

                    @Override
                    public List<String> extensions() {
                        return List.of(".gz");
                    }

                    @Override
                    public InputStream decompress(InputStream raw) {
                        return raw;
                    }
                });
            }
        };
        List<DataSourcePlugin> plugins = List.of(plugin);
        return new DataSourceModule(
            plugins,
            DataSourceCapabilities.build(plugins),
            Settings.EMPTY,
            factory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false
        );
    }

    /**
     * The same dashboard filters as {@link #testVpcHourlyHiveFoldedHintsListTwentyFourFilesOnDefaultFfw}, written the
     * way a dashboard actually sends them: the timestamp is {@code TO_DATETIME("...")} rather than an already-folded
     * {@code DATETIME} literal. That sibling fixture models the plan after conversion, so it never exercised the
     * nested call, and the listing fold refuses an argument that is not yet a literal - so
     * the outer {@code DATE_EXTRACT} could not fold, no hint was emitted, and the listing ran to its bound over the
     * whole glob instead of the one matching day.
     */
    public void testVpcDashboardHintsFoldThroughToDatetime() {
        String glob = "s3://bucket/data/year=*/month=*/day=*/hour=*/*.parquet";
        EsqlFunctionRegistry registry = new EsqlFunctionRegistry();

        Map<String, List<PartitionFilterHintExtractor.PartitionFilterHint>> nested = PartitionFilterHintExtractor.extract(
            FoldDateFunctionFiltersForListing.fold(vpcDashboardFilterPlanViaToDatetime(glob), TEST_CFG, registry)
        );
        List<PartitionFilterHintExtractor.PartitionFilterHint> pathHints = nested.get(glob);
        assertNotNull("TO_DATETIME of a literal must fold so the DATE_EXTRACT above it can", pathHints);
        assertEquals(3, pathHints.size());
        assertEquals(List.of(2026L), pathHints.get(0).values());
        assertEquals(List.of(7L), pathHints.get(1).values());
        assertEquals(List.of(13L), pathHints.get(2).values());

        // The nested form must narrow exactly as the pre-folded form does; a hint set that differs between the two
        // would prune a different set of folders for the same query.
        Map<String, List<PartitionFilterHintExtractor.PartitionFilterHint>> preFolded = PartitionFilterHintExtractor.extract(
            FoldDateFunctionFiltersForListing.fold(vpcDashboardFilterPlan(glob), TEST_CFG, registry)
        );
        List<PartitionFilterHintExtractor.PartitionFilterHint> expected = preFolded.get(glob);
        assertNotNull("the pre-folded sibling fixture must still yield hints, or this comparison proves nothing", expected);
        assertEquals(expected, pathHints);
    }

    /** {@link #vpcDashboardFilterPlan} with the timestamp left as the {@code TO_DATETIME} call a dashboard sends. */
    private static LogicalPlan vpcDashboardFilterPlanViaToDatetime(String path) {
        Source src = Source.EMPTY;
        Expression ts = new UnresolvedFunction(src, "TO_DATETIME", List.of(Literal.keyword(src, "2026-07-13T00:00:00.000Z")));
        Expression condition = new And(
            src,
            new And(
                src,
                new Equals(
                    src,
                    new UnresolvedAttribute(src, "year"),
                    new UnresolvedFunction(src, "DATE_EXTRACT", List.of(Literal.keyword(src, "YEAR"), ts))
                ),
                new Equals(
                    src,
                    new UnresolvedAttribute(src, "month"),
                    new UnresolvedFunction(src, "DATE_EXTRACT", List.of(Literal.keyword(src, "MONTH_OF_YEAR"), ts))
                )
            ),
            new Equals(
                src,
                new UnresolvedAttribute(src, "day"),
                new UnresolvedFunction(src, "DATE_EXTRACT", List.of(Literal.keyword(src, "DAY_OF_MONTH"), ts))
            )
        );
        return new Filter(src, new UnresolvedExternalRelation(src, Literal.keyword(src, path), Map.of()), condition);
    }

    /**
     * The third spelling of the same filter: the timestamp is an inline {@code "..."::datetime} cast rather than a
     * {@code TO_DATETIME(...)} call. The parser does not leave a cast unresolved - it builds the conversion function
     * itself - so the node reaching the listing fold is a {@link ToDatetime} and never an {@code UnresolvedFunction}.
     * A fold dispatching only on the name therefore folded the call form and silently skipped the cast form: no hint
     * was emitted, no error was raised, and the listing ran over the whole glob.
     * <p>
     * Asserted against {@link #vpcDashboardFilterPlan}, the pre-folded fixture, so the two spellings are pinned to
     * prune the same folders rather than merely to produce some hint each.
     */
    public void testVpcDashboardHintsFoldThroughInlineDatetimeCast() {
        String glob = "s3://bucket/data/year=*/month=*/day=*/hour=*/*.parquet";
        EsqlFunctionRegistry registry = new EsqlFunctionRegistry();

        Map<String, List<PartitionFilterHintExtractor.PartitionFilterHint>> cast = PartitionFilterHintExtractor.extract(
            FoldDateFunctionFiltersForListing.fold(vpcDashboardFilterPlanViaInlineCast(glob), TEST_CFG, registry)
        );
        List<PartitionFilterHintExtractor.PartitionFilterHint> pathHints = cast.get(glob);
        assertNotNull("an inline ::datetime cast must fold so the DATE_EXTRACT above it can", pathHints);
        assertEquals(3, pathHints.size());
        assertEquals(List.of(2026L), pathHints.get(0).values());
        assertEquals(List.of(7L), pathHints.get(1).values());
        assertEquals(List.of(13L), pathHints.get(2).values());

        Map<String, List<PartitionFilterHintExtractor.PartitionFilterHint>> preFolded = PartitionFilterHintExtractor.extract(
            FoldDateFunctionFiltersForListing.fold(vpcDashboardFilterPlan(glob), TEST_CFG, registry)
        );
        List<PartitionFilterHintExtractor.PartitionFilterHint> expected = preFolded.get(glob);
        assertNotNull("the pre-folded sibling fixture must still yield hints, or this comparison proves nothing", expected);
        assertEquals(expected, pathHints);
    }

    /**
     * {@link #vpcDashboardFilterPlan} with the timestamp left as the inline cast a query can write.
     * <p>
     * Built through the same factory and configuration marker the parser's {@code castToType} uses, rather than by
     * calling the constructor directly: a test that minted the node itself would keep passing if the parser were
     * changed to build some other node for {@code ::datetime}, which is the only thing this fixture is here to pin.
     */
    private static LogicalPlan vpcDashboardFilterPlanViaInlineCast(String path) {
        Source src = Source.EMPTY;
        Expression ts = EsqlDataTypeConverter.converterFunctionFactory(DataType.DATETIME)
            .apply(src, Literal.keyword(src, "2026-07-13T00:00:00.000Z"), ConfigurationAware.CONFIGURATION_MARKER);
        assertThat(
            "the parser builds ::datetime as a ToDatetime; this fixture is void if it stops doing so",
            ts,
            instanceOf(ToDatetime.class)
        );
        Expression condition = new And(
            src,
            new And(
                src,
                new Equals(
                    src,
                    new UnresolvedAttribute(src, "year"),
                    new UnresolvedFunction(src, "DATE_EXTRACT", List.of(Literal.keyword(src, "YEAR"), ts))
                ),
                new Equals(
                    src,
                    new UnresolvedAttribute(src, "month"),
                    new UnresolvedFunction(src, "DATE_EXTRACT", List.of(Literal.keyword(src, "MONTH_OF_YEAR"), ts))
                )
            ),
            new Equals(
                src,
                new UnresolvedAttribute(src, "day"),
                new UnresolvedFunction(src, "DATE_EXTRACT", List.of(Literal.keyword(src, "DAY_OF_MONTH"), ts))
            )
        );
        return new Filter(src, new UnresolvedExternalRelation(src, Literal.keyword(src, path), Map.of()), condition);
    }

    private static LogicalPlan vpcDashboardFilterPlan(String path) {
        Source src = Source.EMPTY;
        Literal ts = new Literal(src, Instant.parse("2026-07-13T00:00:00Z").toEpochMilli(), DataType.DATETIME);
        Expression condition = new And(
            src,
            new And(
                src,
                new Equals(
                    src,
                    new UnresolvedAttribute(src, "year"),
                    new UnresolvedFunction(src, "DATE_EXTRACT", List.of(Literal.keyword(src, "YEAR"), ts))
                ),
                new Equals(
                    src,
                    new UnresolvedAttribute(src, "month"),
                    new UnresolvedFunction(src, "DATE_EXTRACT", List.of(Literal.keyword(src, "MONTH_OF_YEAR"), ts))
                )
            ),
            new Equals(
                src,
                new UnresolvedAttribute(src, "day"),
                new UnresolvedFunction(src, "DATE_EXTRACT", List.of(Literal.keyword(src, "DAY_OF_MONTH"), ts))
            )
        );
        return new Filter(src, new UnresolvedExternalRelation(src, Literal.keyword(src, path), Map.of()), condition);
    }

    private ExternalSourceResolution resolveForSchemaDiscovery(ExternalSourceResolver resolver, Map<String, Object> config) {
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(GLOB), Map.of(GLOB, new HashMap<>(config)), null, null, Set.of(), Set.of(GLOB), future);
        return future.actionGet();
    }

    private ExternalSourceResolution resolveWithNoRowPaths(ExternalSourceResolver resolver, Set<String> pathsReadingNoRows) {
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(
            resolver,
            List.of(GLOB),
            Map.of(GLOB, new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS))),
            null,
            null,
            Set.of(),
            pathsReadingNoRows,
            future
        );
        return future.actionGet();
    }

    private ExternalSourceResolution resolveFfw(ExternalSourceResolver resolver, Set<String> pathsRequiringStats) {
        return resolveFfwWithConfig(resolver, pathsRequiringStats, configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
    }

    private ExternalSourceResolution resolveFfwWithConfig(
        ExternalSourceResolver resolver,
        Set<String> pathsRequiringStats,
        Map<String, Object> config
    ) {
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(GLOB), Map.of(GLOB, new HashMap<>(config)), null, null, pathsRequiringStats, future);
        return future.actionGet();
    }

    /**
     * Builds a resolver around a stats-returning format reader. When {@code metadataReadCounter} is
     * non-null, every footer read (format-reader metadata call) is counted.
     */
    private ExternalSourceResolver buildStatsResolver(
        StorageProvider storageProvider,
        ThreeFileStats stats,
        AtomicInteger metadataReadCounter,
        ExternalSourceCacheService cacheService
    ) {
        return buildStatsResolver(storageProvider, stats, metadataReadCounter, cacheService, Settings.EMPTY);
    }

    private ExternalSourceResolver buildStatsResolver(
        StorageProvider storageProvider,
        ThreeFileStats stats,
        AtomicInteger metadataReadCounter,
        ExternalSourceCacheService cacheService,
        Settings settings
    ) {
        StubFormatReaderWithStats formatReader = new StubFormatReaderWithStats(stats.schemas(), stats.rowCounts(), metadataReadCounter);
        return buildResolver(
            storageProvider,
            Set.of(FormatSpec.of("parquet", ".parquet")),
            Map.of("parquet", (s, bf) -> formatReader),
            cacheService,
            settings
        );
    }

    private ExternalSourceResolver buildResolver(
        StorageProvider storageProvider,
        Set<FormatSpec> formatSpecs,
        Map<String, FormatReaderFactory> formatReaders,
        ExternalSourceCacheService cacheService,
        Settings settings
    ) {
        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return formatSpecs;
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", stubStorageProviderFactory(storageProvider));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return formatReaders;
            }
        };

        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceCapabilities capabilities = DataSourceCapabilities.build(plugins);
        DataSourceModule module = new DataSourceModule(
            plugins,
            capabilities,
            Settings.EMPTY,
            blockFactory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false
        );

        return new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module, settings, cacheService);
    }

    // ===== dataset-level aggregate key gating =====

    /**
     * The dataset-level aggregate is ROW-COUNT-ONLY, and under the footer implicit-nulls contract an
     * absent per-column stat reads as "all null" — a footer-format {@code COUNT(col)} served from it
     * would fold {@code rowCount - rowCount = 0}, a wrong answer. The key factory is the single gate
     * that disables put, serve, and promise registration together, so it must refuse implicit-nulls
     * formats and admit text formats (the positive control keeps this test from passing vacuously).
     */
    public void testDatasetAggregateKeyRefusedForImplicitNullsFormats() {
        ExternalSourceResolver resolver = datasetGateResolver(null);

        FileList parquetListing = GlobExpander.fileListOf(
            List.of(entry("s3://bucket/data/a.parquet", 100), entry("s3://bucket/data/b.parquet", 200)),
            "s3://bucket/data/*.parquet"
        );
        assertNull(
            "an implicit-nulls (footer) format must not carry a row-count-only dataset aggregate",
            resolver.datasetAggregateKey(parquetListing, "", "", Map.of())
        );

        FileList textListing = GlobExpander.fileListOf(
            List.of(entry("s3://bucket/data/a.ndjson", 100), entry("s3://bucket/data/b.ndjson", 200)),
            "s3://bucket/data/*.ndjson"
        );
        DatasetAggregateKey textKey = resolver.datasetAggregateKey(textListing, "", "", Map.of());
        assertNotNull("a text-format listing must qualify (positive control)", textKey);
        // No isDatasetAggregate() to assert any more: datasetAggregateKey returns a DatasetAggregateKey,
        // so a per-file consumer cannot be handed one and the distinction is the type rather than a flag.
    }

    /**
     * The gate resolves the format the way the READ path does, and any resolution failure refuses
     * rather than throws: the registry rejects an unregistered extension with an
     * {@link IllegalArgumentException}, and the aggregate is an optimization that must never turn a
     * resolvable read into a throw.
     */
    public void testDatasetAggregateKeyUnregisteredExtensionRefusesWithoutThrowing() {
        ExternalSourceResolver resolver = datasetGateResolver(null);
        FileList unknownListing = GlobExpander.fileListOf(
            List.of(entry("s3://bucket/data/a.xyz", 100), entry("s3://bucket/data/b.xyz", 200)),
            "s3://bucket/data/*.xyz"
        );
        assertNull(
            "an unregistered extension must refuse the aggregate, not throw",
            resolver.datasetAggregateKey(unknownListing, "", "", Map.of())
        );
    }

    /**
     * The config {@code format} override wins over the file extension, exactly like the read path:
     * {@code format=parquet} over {@code .ndjson}-named files reads the footer contract, so the
     * row-count-only aggregate must be refused even though the extension alone would qualify.
     */
    public void testDatasetAggregateKeyConfigFormatOverridesExtension() {
        ExternalSourceResolver resolver = datasetGateResolver(null);
        FileList ndjsonNamed = GlobExpander.fileListOf(
            List.of(entry("s3://bucket/data/a.ndjson", 100), entry("s3://bucket/data/b.ndjson", 200)),
            "s3://bucket/data/*.ndjson"
        );
        assertNull(
            "format=parquet must gate .ndjson-named files as parquet (config wins over extension)",
            resolver.datasetAggregateKey(ndjsonNamed, "", "", Map.of("format", "parquet"))
        );
    }

    /**
     * Compressed siblings of one format share one aggregate key regardless of listing order.
     * Last-dot of {@code path(0)} would resolve the format from {@code .csv} on one ordering and {@code .gz} on
     * the other, so the two would not share an identity.
     */
    public void testDatasetAggregateKeyStableAcrossCsvGzListingOrder() {
        ExternalSourceResolver resolver = datasetGateResolver(null);
        String pattern = "s3://bucket/data/*.{csv,csv.gz}";
        StorageEntry csv = entry("s3://bucket/data/a.csv", 100);
        StorageEntry gzipped = entry("s3://bucket/data/b.csv.gz", 200);
        FileList csvThenGz = GlobExpander.fileListOf(List.of(csv, gzipped), pattern);
        FileList gzThenCsv = GlobExpander.fileListOf(List.of(gzipped, csv), pattern);
        assertEquals("s3://bucket/data/a.csv", csvThenGz.path(0).toString());
        assertEquals("s3://bucket/data/b.csv.gz", gzThenCsv.path(0).toString());
        assertEquals(csvThenGz.fileSetFingerprint(), gzThenCsv.fileSetFingerprint());
        DatasetAggregateKey keyA = resolver.datasetAggregateKey(csvThenGz, "", "", Map.of());
        DatasetAggregateKey keyB = resolver.datasetAggregateKey(gzThenCsv, "", "", Map.of());
        assertNotNull("csv+csv.gz must qualify for a dataset aggregate key", keyA);
        assertEquals(keyA, keyB);
    }

    /**
     * Parquet and {@code .parq} are one format. Listing order must not fork the key; the footer
     * implicit-nulls gate still refuses both, so both keys are null.
     */
    public void testDatasetAggregateKeyStableAcrossParquetParqListingOrder() {
        ExternalSourceResolver resolver = datasetGateResolver(null);
        String pattern = "s3://bucket/data/*.{parquet,parq}";
        StorageEntry parquet = entry("s3://bucket/data/a.parquet", 100);
        StorageEntry parq = entry("s3://bucket/data/b.parq", 200);
        FileList parquetThenParq = GlobExpander.fileListOf(List.of(parquet, parq), pattern);
        FileList parqThenParquet = GlobExpander.fileListOf(List.of(parq, parquet), pattern);
        assertEquals("s3://bucket/data/a.parquet", parquetThenParq.path(0).toString());
        assertEquals("s3://bucket/data/b.parq", parqThenParquet.path(0).toString());
        assertEquals(parquetThenParq.fileSetFingerprint(), parqThenParquet.fileSetFingerprint());
        assertEquals(
            resolver.datasetAggregateKey(parquetThenParq, "", "", Map.of()),
            resolver.datasetAggregateKey(parqThenParquet, "", "", Map.of())
        );
        assertNull(
            "parquet (including .parq) still refuses the row-count-only aggregate",
            resolver.datasetAggregateKey(parquetThenParq, "", "", Map.of())
        );
    }

    /**
     * Duplicate-path guard on the write-through: a comma-separated list can name the same file twice;
     * the reconciliation rail's per-file merge folds a per-path MAP (deduplicated) while the scan reads
     * the listing MULTISET, so memoizing that merge under the file-set fingerprint would persist an undercount
     * beyond eviction. A distinct listing is the positive control.
     */
    public void testDatasetAggregateWriteThroughRefusedForDuplicatePaths() {
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(Settings.EMPTY)) {
            ExternalSourceResolver resolver = datasetGateResolver(cacheService);
            SourceMetadata referenceMeta = new SimpleSourceMetadata(List.of(), "ndjson", "s3://bucket/data/a.ndjson");
            Map<String, Object> aggregated = Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L);

            String path = "s3://bucket/data/a.ndjson";
            FileList duplicated = GlobExpander.fileListOf(List.of(entry(path, 100), entry(path, 100)), path + "," + path);
            DatasetAggregateKey duplicatedKey = resolver.datasetAggregateKey(duplicated, "", "", Map.of());
            assertNotNull("the key factory itself does not police duplicates", duplicatedKey);
            Map<String, Object> served = resolver.applyDatasetAggregate(
                null,
                new ExternalSourceResolver.DatasetAggregatePrefetch(duplicatedKey, null),
                aggregated,
                duplicated,
                referenceMeta,
                Map.of()
            );
            assertSame("the per-file merge is still served to this query", aggregated, served);
            assertNull("a duplicate-path merge must not be memoized", cacheService.getDatasetAggregate(duplicatedKey));

            FileList distinct = GlobExpander.fileListOf(
                List.of(entry("s3://bucket/data/a.ndjson", 100), entry("s3://bucket/data/b.ndjson", 200)),
                "s3://bucket/data/*.ndjson"
            );
            DatasetAggregateKey distinctKey = resolver.datasetAggregateKey(distinct, "", "", Map.of());
            resolver.applyDatasetAggregate(
                null,
                new ExternalSourceResolver.DatasetAggregatePrefetch(distinctKey, null),
                aggregated,
                distinct,
                referenceMeta,
                Map.of()
            );
            Map<String, Object> memoized = cacheService.getDatasetAggregate(distinctKey);
            assertNotNull("a distinct-path merge writes through (positive control)", memoized);
            assertEquals(100L, memoized.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    /**
     * Hot-path guard: once the aggregate is memoized under the fingerprint key, a repeat warm resolve
     * whose prefetch HIT must NOT re-scan paths and re-write it — the set-identity key guarantees the
     * memoized count is current, and the prefetch's read already kept the entry alive. The differing
     * merge count here is only a probe to observe whether the (skipped) write-through fired.
     */
    public void testDatasetAggregateWriteThroughSkippedWhenPrefetchHit() {
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(Settings.EMPTY)) {
            ExternalSourceResolver resolver = datasetGateResolver(cacheService);
            SourceMetadata referenceMeta = new SimpleSourceMetadata(List.of(), "ndjson", "s3://bucket/data/a.ndjson");
            FileList distinct = GlobExpander.fileListOf(
                List.of(entry("s3://bucket/data/a.ndjson", 100), entry("s3://bucket/data/b.ndjson", 200)),
                "s3://bucket/data/*.ndjson"
            );
            DatasetAggregateKey key = resolver.datasetAggregateKey(distinct, "", "", Map.of());

            // First warm resolve, prefetch missed (null): the successful merge writes through.
            resolver.applyDatasetAggregate(
                null,
                new ExternalSourceResolver.DatasetAggregatePrefetch(key, null),
                Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L),
                distinct,
                referenceMeta,
                Map.of()
            );
            Map<String, Object> memoized = cacheService.getDatasetAggregate(key);
            assertNotNull("first merge writes through", memoized);
            assertEquals(100L, memoized.get(SourceStatisticsSerializer.STATS_ROW_COUNT));

            // Second warm resolve, prefetch HIT (non-null): the write-through is skipped, so the probe
            // count (999) is NOT persisted — the memoized value stays as first written.
            Map<String, Object> served = resolver.applyDatasetAggregate(
                null,
                new ExternalSourceResolver.DatasetAggregatePrefetch(key, memoized),
                Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 999L),
                distinct,
                referenceMeta,
                Map.of()
            );
            assertEquals("the current merge is still served to this query", 999L, served.get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertEquals(
                "prefetch hit => write-through skipped, memoized value unchanged",
                100L,
                cacheService.getDatasetAggregate(key).get(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
        }
    }

    /**
     * The needed-path counters must fire from the serve decision: a needed-and-present serve bumps
     * dataset_aggregate.hits, a needed-and-absent serve bumps dataset_aggregate.misses, and they share
     * the "the per-file merge was incomplete" denominator. Guards against silently zeroing the metric
     * (the get side deliberately counts nothing).
     */
    public void testApplyDatasetAggregateCountsHitAndMissOnNeededPath() {
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(Settings.EMPTY)) {
            ExternalSourceResolver resolver = datasetGateResolver(cacheService);
            SourceMetadata referenceMeta = new SimpleSourceMetadata(List.of(), "ndjson", "s3://bucket/data/a.ndjson");
            FileList distinct = GlobExpander.fileListOf(
                List.of(entry("s3://bucket/data/a.ndjson", 100), entry("s3://bucket/data/b.ndjson", 200)),
                "s3://bucket/data/*.ndjson"
            );
            DatasetAggregateKey key = resolver.datasetAggregateKey(distinct, "", "", Map.of());

            // Needed (per-file merge null) AND present (prefetch hit) -> one hit, no miss.
            resolver.applyDatasetAggregate(
                null,
                new ExternalSourceResolver.DatasetAggregatePrefetch(key, Map.of(SourceStatisticsSerializer.STATS_ROW_COUNT, 100L)),
                null,
                distinct,
                referenceMeta,
                Map.of()
            );
            assertEquals(1L, cacheService.usageStats().get("dataset_aggregate.hits"));
            assertEquals(0L, cacheService.usageStats().get("dataset_aggregate.misses"));

            // Needed AND absent (prefetch miss) -> one miss, hit unchanged.
            resolver.applyDatasetAggregate(
                null,
                new ExternalSourceResolver.DatasetAggregatePrefetch(key, null),
                null,
                distinct,
                referenceMeta,
                Map.of()
            );
            assertEquals(1L, cacheService.usageStats().get("dataset_aggregate.hits"));
            assertEquals(1L, cacheService.usageStats().get("dataset_aggregate.misses"));
        }
    }

    /**
     * The budget threshold itself, derived rather than hardcoded. Whether the stop fires at all is
     * {@code fileCount * entry.estimatedBytes() > schemaBudget}, and {@code schemaBudget} is a fifth of
     * {@code esql.external.cache.size} — so the firing condition is arithmetic on a number no API exposes.
     * The entry is weighed by resolving once at a generous size and reading the retained weight back, not by
     * building a bare {@link SchemaCacheEntry} from the fixture's schema: the live record carries its
     * fingerprints and stamps in {@code safeMetadata} and weighs nearly twice what a metadata-less one does. A
     * boundary inverted from the bare figure sits far below the real one, so both sides of it admit and a
     * re-carved schema slice passes unnoticed — which is what this test did when its refusing side was a 44%
     * undershoot and its admitting side 36x over.
     */
    public void testTheStopFiresOnlyOnceTheSchemaBudgetIsExceeded() throws Exception {
        long[] probe = gatherStatsWithCacheBytes(1024L * 1024L);
        assertEquals("the probe must retain every file's record, or the weight read back is not the fan-out's", 3L, probe[1]);
        assertEquals("three files sharing one schema must weigh the same, or there is no single boundary", 0L, probe[2] % probe[1]);
        long entryBytes = probe[2] / probe[1];
        assertThat("a real entry must cost something, or the threshold below is meaningless", entryBytes, greaterThan(0L));

        // The schema slice is a fifth of esql.external.cache.size (see ExternalSourceCacheService), so a total
        // of (3e - 1) * 5 lands the slice one byte under fileCount * entryBytes and 3e * 5 lands it exactly on
        // it. Inverted from the carve rather than hardcoded, so a reshare moves this boundary with it.
        long refusingCacheBytes = (3 * entryBytes - 1) * 5;
        long admittingCacheBytes = (3 * entryBytes) * 5;

        long[] refusing = gatherStatsWithCacheBytes(refusingCacheBytes);
        assertEquals(
            "one byte under the boundary admission refuses from the anchor, so nothing is retained and the gather stops at 1",
            1L,
            refusing[0]
        );
        // The node metrics carry the same verdict: one refusal, and a gather that resolved only the anchor's slot.
        assertEquals("the gather resolved only the anchor", 1L, refusing[3]);
        assertEquals("the refusal reaches the node registry", 1L, refusing[4]);
        long[] admitting = gatherStatsWithCacheBytes(admittingCacheBytes);
        // Three, not four: both resolves here are cacheable, so the anchor is served from the schema cache
        // inside the stats loop and only the two non-anchor files are read. Four is the non-cacheable shape.
        assertEquals("exactly at the boundary admission admits, so the fan-out completes and warms the rail", 3L, admitting[0]);
        assertEquals("an admitted gather resolves every listed file", 3L, admitting[3]);
        assertEquals("and records no refusal", 0L, admitting[4]);
    }

    /**
     * A refused gather that then fails records the refusal once and no resolved-file sample. Admission refuses at
     * the first miss, before {@code c}'s read fails: under {@code union_by_name} every file is needed, so the
     * resolve fails with the read's error; under {@code first_file_wins}, row counts keep the fold live and the
     * failed statistics gather only leaves the aggregate incomplete.
     */
    public void testRefusedGatherThatFailsRecordsOnlyTheRefusal() throws Exception {
        long entryBytes = ndEntryBytes();
        Map<String, Long> rowCounts = Map.of(ND_FILES.get(0), 1L, ND_FILES.get(1), 1L, ND_FILES.get(2), 1L);
        for (FormatReader.SchemaResolution mode : List.of(
            FormatReader.SchemaResolution.UNION_BY_NAME,
            FormatReader.SchemaResolution.FIRST_FILE_WINS
        )) {
            try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(ndCacheSettings(entryBytes * 5))) {
                RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
                PlainActionFuture<ExternalSourceResolution> future = resolveNd(
                    ndResolver(cacheService, ND_FILES.get(2), rowCounts, new AtomicInteger(), meterRegistry),
                    mode
                );
                if (mode == FormatReader.SchemaResolution.UNION_BY_NAME) {
                    // The read's own failure, as the client sees it: its type, without the message, which may name the location.
                    Exception e = expectThrows(IllegalArgumentException.class, () -> future.actionGet(SAFE_AWAIT_TIMEOUT));
                    assertThat(e.getMessage(), containsString("(IllegalArgumentException)"));
                } else {
                    assertNotNull(soleResolvedSource(safeGet(future), ND_GLOB));
                    assertEquals(1L, cacheService.usageStats().get("stats_aggregate.incomplete"));
                }
                assertEquals(mode.toString(), 1L, ndFanOutRefusals(meterRegistry));
                assertThat(mode.toString(), ndFilesResolved(meterRegistry), empty());
            }
        }
    }

    /** A warm gather resolves every file from the schema cache: the files resolved are not storage requests. */
    public void testWarmGatherResolvesEveryFileWithoutReads() throws Exception {
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(ndCacheSettings(1024L * 1024L))) {
            RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
            AtomicInteger reads = new AtomicInteger();
            ExternalSourceResolver resolver = ndResolver(cacheService, null, Map.of(), reads, meterRegistry);
            for (int pass = 0; pass < 2; pass++) {
                assertNotNull(soleResolvedSource(safeGet(resolveNd(resolver)), ND_GLOB));
            }
            assertEquals("only the cold pass reads", 3, reads.get());
            assertEquals(List.of(3L, 3L), ndFilesResolved(meterRegistry).stream().map(Measurement::getLong).toList());
        }
    }

    /** Telemetry that throws on every record cannot fail a gather, refused or not, nor keep it from completing its work. */
    public void testThrowingTelemetryDoesNotFailTheGather() throws Exception {
        long entryBytes = ndEntryBytes();
        for (boolean refused : new boolean[] { true, false }) {
            long cacheBytes = refused ? (3 * entryBytes - 1) * 5 : 1024L * 1024L;
            try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(ndCacheSettings(cacheBytes))) {
                ExternalSourceResolver resolver = ndResolver(cacheService, null, Map.of(), new AtomicInteger(), throwingMeterRegistry());
                assertNotNull(soleResolvedSource(safeGet(resolveNd(resolver)), ND_GLOB));
                Map<String, Object> stats = cacheService.usageStats();
                assertEquals(refused ? 1L : 0L, stats.get("schema_fan_out.refused"));
                assertEquals("the anchor alone, or every file", refused ? 1L : 3L, ((Number) stats.get("schema_cache.count")).longValue());
            }
        }
    }

    /** A registry whose every instrument throws on record. */
    private static RecordingMeterRegistry throwingMeterRegistry() {
        return new RecordingMeterRegistry() {
            @Override
            protected LongCounter buildLongCounter(String name, String description, String unit) {
                return new LongCounter() {
                    @Override
                    public void increment() {
                        throw new IllegalStateException("boom");
                    }

                    @Override
                    public void incrementBy(long inc) {
                        throw new IllegalStateException("boom");
                    }

                    @Override
                    public void incrementBy(long inc, Map<String, Object> attributes) {
                        throw new IllegalStateException("boom");
                    }

                    @Override
                    public String getName() {
                        return name;
                    }
                };
            }

            @Override
            protected LongHistogram buildLongHistogram(String name, String description, String unit) {
                return new LongHistogram() {
                    @Override
                    public void record(long value) {
                        throw new IllegalStateException("boom");
                    }

                    @Override
                    public void record(long value, Map<String, Object> attributes) {
                        throw new IllegalStateException("boom");
                    }

                    @Override
                    public String getName() {
                        return name;
                    }
                };
            }
        };
    }

    /**
     * The refusal is now counted, so the verdict that forks the read path is observable. Pinned alongside the
     * threshold test because a counter nobody asserts is a counter that silently stops incrementing.
     */
    public void testAdmissionRefusalIsCounted() throws Exception {
        Settings refusing = Settings.builder()
            .put("esql.external.cache.size", "1kb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(refusing)) {
            assertEquals(0L, cacheService.usageStats().get("schema_fan_out.refused"));
            String glob = "s3://bucket/nd/*.ndjson";
            String a = "s3://bucket/nd/a.ndjson", b = "s3://bucket/nd/b.ndjson", c = "s3://bucket/nd/c.ndjson";
            List<DatasetField> schema = List.of(attr("x", DataType.LONG));
            Map<String, List<DatasetField>> schemas = Map.of(a, schema, b, schema, c, schema);
            StubStorageProvider provider = new StubStorageProvider(
                Map.of("s3://bucket/nd/", List.of(entry(a, 100), entry(b, 200), entry(c, 300))),
                schemas
            );
            ExternalSourceResolver resolver = ndjsonPromiseResolver(provider, schemas, Map.of(), cacheService, null);
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(
                resolver,
                List.of(glob),
                Map.of(glob, new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS))),
                null,
                null,
                Set.of(glob),
                future
            );
            assertNotNull(soleResolvedSource(future.actionGet(), glob));
            assertEquals("the refused fan-out must be counted once", 1L, cacheService.usageStats().get("schema_fan_out.refused"));
            assertNotNull("the budget it was compared against is reported too", cacheService.usageStats().get("schema_budget_bytes"));
        }
    }

    /**
     * An over-budget cold CSV FIRST_FILE_WINS resolve with requiresStats must pre-size {@code SchemaFanOutAdmission}
     * from the anchor and stop at 1 read without dispatching a {@code <= metadataReadConcurrency} wave of non-anchor GETs.
     */
    public void testOverBudgetColdCsvStatsFirstFileWinsStopsAtAnchorWithoutWave() throws Exception {
        int fileCount = 20;
        int concurrency = 8;
        List<DatasetField> schema = List.of(attr("x", DataType.LONG), attr("y", DataType.KEYWORD));
        // Cache holds a single anchor entry comfortably (~1.5 KB) while 20 * entryBytes >> schemaBudget (2 KB).
        Settings cacheSettings = Settings.builder()
            .put("esql.external.cache.size", "10kb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();
        String glob = "s3://bucket/wave/*.csv";
        List<StorageEntry> listing = new ArrayList<>(fileCount);
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        for (int i = 0; i < fileCount; i++) {
            String path = String.format(Locale.ROOT, "s3://bucket/wave/f%02d.csv", i);
            listing.add(entry(path, 100 + i));
            schemas.put(path, schema);
        }
        ExecutorService resolverExecutor = Executors.newSingleThreadExecutor();
        ExecutorService readPool = Executors.newFixedThreadPool(concurrency);
        CountDownLatch waveGate = new CountDownLatch(1);
        AtomicInteger totalReads = new AtomicInteger();
        AtomicInteger nonAnchorInFlight = new AtomicInteger();
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheSettings)) {
            StubStorageProvider storageProvider = new StubStorageProvider(Map.of("s3://bucket/wave/", listing), schemas);
            NoConfigFormatReader csvReader = new NoConfigFormatReader() {
                @Override
                public String formatName() {
                    return "csv";
                }

                @Override
                public List<String> fileExtensions() {
                    return List.of(".csv");
                }

                @Override
                public RowPositionStrategy rowPositionStrategy() {
                    return PassThroughRowPositionStrategy.INSTANCE;
                }

                @Override
                public AggregatePushdownSupport aggregatePushdownSupport() {
                    return new TextAggregatePushdownSupport();
                }

                @Override
                public SourceMetadata metadata(StorageObject object) {
                    return new SimpleSourceMetadata(schema, "csv", object.path().toString());
                }

                @Override
                public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
                    throw new UnsupportedOperationException();
                }

                @Override
                public void close() {}

                @Override
                public void metadataAsync(StorageObject object, Executor executor, ActionListener<SourceMetadata> listener) {
                    readPool.execute(() -> {
                        try {
                            int readIndex = totalReads.getAndIncrement();
                            if (readIndex > 0) {
                                int cur = nonAnchorInFlight.incrementAndGet();
                                if (cur >= concurrency) {
                                    waveGate.countDown();
                                }
                                if (waveGate.await(30, TimeUnit.SECONDS) == false) {
                                    listener.onFailure(new IllegalStateException("wave gate timed out"));
                                    return;
                                }
                                nonAnchorInFlight.decrementAndGet();
                            }
                            listener.onResponse(metadata(object));
                        } catch (Exception e) {
                            listener.onFailure(e);
                        }
                    });
                }
            };
            ExternalSourceResolver resolver = createCsvResolverWithReader(
                storageProvider,
                csvReader,
                cacheService,
                resolverExecutor,
                concurrency
            );

            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(
                resolver,
                List.of(glob),
                Map.of(glob, new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS))),
                null,
                null,
                Set.of(glob),
                future
            );
            assertNotNull(soleResolvedSource(future.actionGet(30, TimeUnit.SECONDS), glob));
            assertEquals("over-budget text gather must stop at the anchor read without dispatching a wave", 1, totalReads.get());
            assertEquals(1L, cacheService.usageStats().get("schema_fan_out.refused"));
        } finally {
            waveGate.countDown();
            readPool.shutdownNow();
            resolverExecutor.shutdownNow();
        }
    }

    /**
     * Under {@code skip_row}, a sibling whose first rows look numeric can still contain text before the end of
     * the full sample. Sharing the sample budget across files would infer that column as numeric on the sibling,
     * causing commit-time reconciliation to classify it as pinned and strip the sibling's row count under
     * {@code skip_row} — breaking the warm {@code COUNT(*)} promise. Full-depth sampling preserves {@code KEYWORD}
     * on the sibling, leaves {@code pinnedColumnsOf} empty, and lets warm {@code COUNT(*)} hit cache.
     */
    public void testSkipRowStatsGatherKeepsFullSampleDepthAndWarmsLateTextCount() throws Exception {
        int fileCount = 8;
        int sampleSize = 800;
        Map<String, byte[]> files = new LinkedHashMap<>();
        // Anchor f0 has text on row 0 (inferred KEYWORD); siblings f1..f7 have numeric rows 0..499 and text on row 500
        // (past a 100-row shared sample, inside the 800-row full sample).
        files.put("s3://bucket/data/f0.csv", csvRowsWithTextRow(1_000, 0));
        for (int i = 1; i < fileCount; i++) {
            files.put("s3://bucket/data/f" + i + ".csv", csvRowsWithTextRow(1_000, 500));
        }
        List<Integer> observedShares = Collections.synchronizedList(new ArrayList<>());
        List<Integer> sampledRowsPerFile = Collections.synchronizedList(new ArrayList<>());
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver resolver = createMeteredCsvResolver(
                files,
                cacheService,
                reader -> new SampleRowsRecordingFormatReader(reader, sampledRowsPerFile, observedShares)
            );
            String glob = "s3://bucket/data/*.csv";
            Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
            config.put("schema_sample_size", sampleSize);
            config.put(ErrorPolicy.CONFIG_ERROR_MODE, "skip_row");

            PlainActionFuture<ExternalSourceResolution> coldFuture = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>(config)), null, null, Set.of(glob), coldFuture);
            ExternalSourceResolution.ResolvedSource cold = soleResolvedSource(coldFuture.actionGet(), glob);

            assertThat("skip_row stats gather must keep full sample depth (share=1)", observedShares, not(hasItem(greaterThan(1))));
            assertEquals(fileCount, sampledRowsPerFile.size());
            for (int rows : sampledRowsPerFile) {
                assertEquals(sampleSize, rows);
            }

            // Simulate commit-time pin detection and row-count stripping under skip_row.
            Map<String, Object> effectiveConfig = new HashMap<>(config);
            effectiveConfig.put(FormatNameResolver.CONFIG_FORMAT, "csv");
            String fingerprint = resolver.formatConfigIdentity(StoragePath.of("s3://bucket/data/f0.csv").objectName(), effectiveConfig);
            String readConfig = ReadConfigFingerprint.of(cold.metadata().schema(), DeclaredReadSpec.NONE);
            boolean anchorPinned = ExternalSourceResolver.isAnchorPinnedFirstFileWins(glob, effectiveConfig, DeclaredReadSpec.NONE);
            assertTrue(anchorPinned);

            Map<String, List<Map<String, Object>>> contributions = new LinkedHashMap<>();
            for (int i = 0; i < fileCount; i++) {
                String path = "s3://bucket/data/f" + i + ".csv";
                SchemaReconciliation.FileSchemaInfo info = cold.schemaMap().get(StoragePath.of(path));
                Set<String> pinned = ExternalSourceResolver.pinnedColumnsOf(info, anchorPinned, DeclaredReadSpec.NONE);
                assertEquals("late-text sibling must match anchor KEYWORD with full sample depth: " + path, Set.of(), pinned);
                Map<String, Object> contrib = SourceStatisticsSerializer.removeColumnStatFamilies(
                    promiseContribution(fingerprint, readConfig, 1_000L),
                    pinned,
                    true
                );
                contributions.put(path, List.of(contrib));
            }
            cacheService.reconcileSourceStatsFromContributions(contributions);

            PlainActionFuture<ExternalSourceResolution> warmFuture = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>(config)), null, null, Set.of(glob), warmFuture);
            ExternalSourceResolution.ResolvedSource warm = soleResolvedSource(warmFuture.actionGet(), glob);
            assertEquals(
                "warm skip_row COUNT must hit dataset-aggregate promise without re-scan",
                fileCount * 1_000L,
                warm.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)
            );
        }
    }

    /**
     * Characterization guard + P2 bound-read regression: when an anchor's own inferred-read address carries no row
     * count (or differs from the query's bound read configuration, e.g. a non-strict declared {@code date} format on
     * an already-inferred date column), slot 0 must resolve its statistics from the bound read address so global
     * {@code MIN}/{@code MAX} and {@code COUNT} are preserved with zero remote reads; and conversely, own-read
     * statistics must not leak when the bound read is cold.
     */
    public void testWarmCsvMinQueryFoldsFromHarvestedPerFileStatsWithZeroGets() throws Exception {
        String glob = "s3://bucket/warm/*.csv";
        String f0 = "s3://bucket/warm/f0.csv";
        String f1 = "s3://bucket/warm/f1.csv";
        String f2 = "s3://bucket/warm/f2.csv";
        List<DatasetField> schema = List.of(attr("x", DataType.LONG), attr("ts", DataType.DATETIME));
        Map<String, List<DatasetField>> schemas = Map.of(f0, schema, f1, schema, f2, schema);
        List<StorageEntry> listing = List.of(entry(f0, 100), entry(f1, 200), entry(f2, 300));
        StubStorageProvider provider = new StubStorageProvider(Map.of("s3://bucket/warm/", listing), schemas);
        AtomicInteger metadataReads = new AtomicInteger();
        DatasetMapping boundMapping = new DatasetMapping(
            new DatasetMapping.Mappings(
                DatasetMapping.Dynamic.TRUE,
                Map.of("ts", DatasetFieldMapping.withFormat("date", null, "yyyy-MM-dd"))
            )
        );
        DeclaredReadSpec boundSpec = DeclaredReadSpec.of(Map.of(), Map.of("ts", "yyyy-MM-dd"), Set.of("ts"), SchemaProvenance.INFERRED);
        String ownReadConfig = ReadConfigFingerprint.of(schema, DeclaredReadSpec.NONE);
        String boundReadConfig = ReadConfigFingerprint.of(schema, boundSpec);
        assertNotEquals(ownReadConfig, boundReadConfig);

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver resolver = csvPromiseResolver(provider, schemas, Map.of(), cacheService, metadataReads);
            Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
            PlainActionFuture<ExternalSourceResolution> coldFuture = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>(config)), null, null, Set.of(glob), coldFuture);
            ExternalSourceResolution.ResolvedSource cold = soleResolvedSource(coldFuture.actionGet(), glob);
            assertEquals(3, metadataReads.get());

            Object fingerprint = cold.metadata().sourceMetadata().get(ExternalStats.CONFIG_FINGERPRINT_KEY);
            // Reconcile f0/f1/f2 on ownReadConfig and verify cold-bound isolation first: ownReadConfig stats must not
            // satisfy boundReadConfig.
            cacheService.reconcileSourceStatsFromContributions(
                Map.of(
                    f0,
                    List.of(csvColStatsContribution(fingerprint, ownReadConfig, 10L, 100L, 200L)),
                    f1,
                    List.of(csvColStatsContribution(fingerprint, ownReadConfig, 20L, 100L, 200L)),
                    f2,
                    List.of(csvColStatsContribution(fingerprint, ownReadConfig, 30L, 100L, 200L))
                )
            );
            metadataReads.set(0);
            PlainActionFuture<ExternalSourceResolution> coldBoundFuture = new PlainActionFuture<>();
            resolvePaths(
                resolver,
                List.of(glob),
                Map.of(glob, new HashMap<>(config)),
                null,
                Map.of(glob, boundMapping),
                Set.of(glob),
                coldBoundFuture
            );
            ExternalSourceResolution.ResolvedSource coldBound = soleResolvedSource(coldBoundFuture.actionGet(), glob);
            assertEquals(boundSpec, coldBound.declaredReadSpec());
            assertEquals("bound resolve must serve schema from cache without GETs", 0, metadataReads.get());
            assertEquals(Boolean.TRUE, coldBound.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL));
            assertNull(
                "own-read stats must not satisfy a different bound read",
                SplitStats.resolveEffectiveStats(List.of(), coldBound.metadata().sourceMetadata())
            );

            // Now reconcile boundReadConfig across all 3 files while f0's own address keeps stale [100..200] stats,
            // so any slot-0 own-read leak corrupts or drops the bound fold.
            cacheService.reconcileSourceStatsFromContributions(
                Map.of(
                    f0,
                    List.of(csvColStatsContribution(fingerprint, boundReadConfig, 10L, 10L, 20L)),
                    f1,
                    List.of(csvColStatsContribution(fingerprint, boundReadConfig, 20L, 5L, 30L)),
                    f2,
                    List.of(csvColStatsContribution(fingerprint, boundReadConfig, 30L, 15L, 25L))
                )
            );

            metadataReads.set(0);
            PlainActionFuture<ExternalSourceResolution> warmBoundFuture = new PlainActionFuture<>();
            resolvePaths(
                resolver,
                List.of(glob),
                Map.of(glob, new HashMap<>(config)),
                null,
                Map.of(glob, boundMapping),
                Set.of(glob),
                warmBoundFuture
            );
            ExternalSourceResolution.ResolvedSource warm = soleResolvedSource(warmBoundFuture.actionGet(), glob);
            assertEquals("warm bound resolve must serve from cached per-file stats without GETs", 0, metadataReads.get());
            assertEquals(5L, warm.metadata().sourceMetadata().get(SourceStatisticsSerializer.columnMinKey("x")));
            assertEquals(30L, warm.metadata().sourceMetadata().get(SourceStatisticsSerializer.columnMaxKey("x")));
            assertEquals(60L, warm.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertEquals(boundReadConfig, warm.metadata().sourceMetadata().get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY));
        }
    }

    /**
     * Even when {@code SchemaFanOutAdmission} refuses due to a tiny schema budget, a Parquet {@code FIRST_FILE_WINS}
     * resolve still has footer statistics on the anchor and therefore must fan out all footers to fold exact stats.
     */
    public void testParquetStatsFirstFileWinsOverSchemaBudgetStillFansOutFooters() throws Exception {
        // Hold a single anchor entry comfortably (~1.4 KB) while 10 * entryBytes >> schemaBudget (2 KB).
        Settings overBudgetCache = Settings.builder()
            .put("esql.external.cache.size", "10kb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();
        String glob = "s3://bucket/parq/*.parquet";
        List<DatasetField> schema = List.of(attr("x", DataType.LONG));
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        Map<String, Long> rowCounts = new HashMap<>();
        List<StorageEntry> listing = new ArrayList<>();
        int fileCount = 10;
        long expectedRowCount = 0;
        for (int i = 0; i < fileCount; i++) {
            String path = "s3://bucket/parq/p" + i + ".parquet";
            long count = (i + 1) * 10L;
            expectedRowCount += count;
            schemas.put(path, schema);
            rowCounts.put(path, count);
            listing.add(entry(path, 100 + i));
        }
        StubStorageProvider provider = new StubStorageProvider(Map.of("s3://bucket/parq/", listing), schemas);
        AtomicInteger metadataReads = new AtomicInteger();
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(overBudgetCache)) {
            StubFormatReaderWithStats reader = new StubFormatReaderWithStats(schemas, rowCounts, metadataReads);
            ExternalSourceResolver resolver = createResolverWithReader(provider, reader, cacheService);
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(
                resolver,
                List.of(glob),
                Map.of(glob, new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS))),
                null,
                null,
                Set.of(glob),
                future
            );
            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(future.actionGet(), glob);
            assertEquals("Parquet must read all 10 footers despite refused schema budget", fileCount, metadataReads.get());
            assertEquals(expectedRowCount, resolved.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertEquals(1L, cacheService.usageStats().get("schema_fan_out.refused"));
        }
    }

    /**
     * When a wide Parquet anchor leads narrow siblings whose actual total footprint fits the schema budget,
     * pre-sizing admission from the anchor would refuse caching the siblings on the cold resolve and force every
     * subsequent warm resolve to re-read their footers. Live footer folds keep first-miss sizing on sibling 1 so
     * all entries are cached and the warm resolve reads zero footers.
     */
    public void testWideParquetAnchorStillCachesNarrowSiblingsForWarmResolve() throws Exception {
        List<DatasetField> wideSchema = new ArrayList<>();
        for (int c = 0; c < 8; c++) {
            wideSchema.add(attr("c" + c, DataType.LONG));
        }
        List<DatasetField> narrowSchema = List.of(attr("c0", DataType.LONG));
        long anchorWeight = measureParquetEntryWeight("s3://bucket/probe/wide.parquet", wideSchema);
        long siblingWeight = measureParquetEntryWeight("s3://bucket/probe/narrow.parquet", narrowSchema);
        assertThat("wide anchor must weigh more than narrow sibling", anchorWeight, greaterThan(siblingWeight));

        int fileCount = 10;
        long schemaBudget = anchorWeight + (long) fileCount * siblingWeight;
        assertThat(
            "anchor entry must fit schema_cache max_entry_bytes (schemaBudget / 4)",
            anchorWeight,
            lessThanOrEqualTo(schemaBudget / 4)
        );
        assertThat(
            "anchor-based pre-size must exceed schemaBudget so only first-miss sibling sizing admits",
            (long) fileCount * anchorWeight,
            greaterThan(schemaBudget)
        );

        Settings fittingCache = Settings.builder()
            .put("esql.external.cache.size", (schemaBudget * 5) + "b")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();
        String glob = "s3://bucket/parq/*.parquet";
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        Map<String, Long> rowCounts = new HashMap<>();
        List<StorageEntry> listing = new ArrayList<>();
        long expectedRowCount = 0;
        for (int i = 0; i < fileCount; i++) {
            String path = "s3://bucket/parq/p" + i + ".parquet";
            long count = (i + 1) * 10L;
            expectedRowCount += count;
            schemas.put(path, i == 0 ? wideSchema : narrowSchema);
            rowCounts.put(path, count);
            listing.add(entry(path, 100 + i));
        }
        StubStorageProvider provider = new StubStorageProvider(Map.of("s3://bucket/parq/", listing), schemas);
        AtomicInteger metadataReads = new AtomicInteger();
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(fittingCache)) {
            StubFormatReaderWithStats reader = new StubFormatReaderWithStats(schemas, rowCounts, metadataReads);
            ExternalSourceResolver resolver = createResolverWithReader(provider, reader, cacheService);
            Map<String, Object> config = configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS);

            PlainActionFuture<ExternalSourceResolution> coldFuture = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>(config)), null, null, Set.of(glob), coldFuture);
            ExternalSourceResolution.ResolvedSource cold = soleResolvedSource(coldFuture.actionGet(), glob);
            assertEquals("cold Parquet resolve reads all footers", fileCount, metadataReads.get());
            assertEquals(expectedRowCount, cold.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
            assertEquals(0L, cacheService.usageStats().get("schema_fan_out.refused"));

            metadataReads.set(0);
            PlainActionFuture<ExternalSourceResolution> warmFuture = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>(config)), null, null, Set.of(glob), warmFuture);
            ExternalSourceResolution.ResolvedSource warm = soleResolvedSource(warmFuture.actionGet(), glob);
            assertEquals("warm Parquet resolve must reuse cached narrow siblings with zero GETs", 0, metadataReads.get());
            assertEquals(expectedRowCount, warm.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
        }
    }

    private long measureParquetEntryWeight(String path, List<DatasetField> schema) throws Exception {
        Settings probeCache = Settings.builder()
            .put("esql.external.cache.size", "1mb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();
        Map<String, List<DatasetField>> schemas = Map.of(path, schema);
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(probeCache)) {
            StubStorageProvider provider = new StubStorageProvider(Map.of(), schemas);
            StubFormatReaderWithStats reader = new StubFormatReaderWithStats(schemas, Map.of(path, 10L), new AtomicInteger());
            ExternalSourceResolver resolver = createResolverWithReader(provider, reader, cacheService);
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(path), Map.of(path, new HashMap<>()), null, null, Set.of(path), future);
            assertNotNull(soleResolvedSource(future.actionGet(), path));
            assertEquals(1L, ((Number) cacheService.usageStats().get("schema_cache.count")).longValue());
            return ((Number) cacheService.usageStats().get("schema_cache.weight_bytes")).longValue();
        }
    }

    private static Map<String, Object> csvColStatsContribution(
        @Nullable Object configFingerprint,
        String readConfig,
        long rowCount,
        long min,
        long max
    ) {
        Map<String, Object> contribution = new LinkedHashMap<>(promiseContribution(null, readConfig, rowCount));
        if (configFingerprint != null) {
            contribution.put(ExternalStats.CONFIG_FINGERPRINT_KEY, configFingerprint);
        } else {
            contribution.remove(ExternalStats.CONFIG_FINGERPRINT_KEY);
        }
        contribution.put(SourceStatisticsSerializer.columnMinKey("x"), min);
        contribution.put(SourceStatisticsSerializer.columnMaxKey("x"), max);
        contribution.put(SourceStatisticsSerializer.columnValueCountKey("x"), rowCount);
        contribution.put(SourceStatisticsSerializer.columnNullCountKey("x"), 0L);
        return contribution;
    }

    private ExternalSourceResolver csvPromiseResolver(
        StorageProvider storageProvider,
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, Long> rowCountsByPath,
        ExternalSourceCacheService cacheService,
        AtomicInteger metadataReadCounter
    ) {
        StubFormatReaderWithStats reader = new StubFormatReaderWithStats(schemasByPath, rowCountsByPath, metadataReadCounter) {
            @Override
            public String formatName() {
                return "csv";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".csv");
            }

            @Override
            public AggregatePushdownSupport aggregatePushdownSupport() {
                return new TextAggregatePushdownSupport();
            }

            @Override
            public SourceMetadata metadata(StorageObject object) {
                SourceMetadata inner = super.metadata(object);
                return new SimpleSourceMetadata(
                    inner.schema(),
                    "csv",
                    inner.location(),
                    inner.statistics().orElse(null),
                    null,
                    inner.sourceMetadata(),
                    inner.config()
                );
            }
        };
        return createCsvResolverWithReader(storageProvider, reader, cacheService, EsExecutors.DIRECT_EXECUTOR_SERVICE, 4);
    }

    private ExternalSourceResolver createCsvResolverWithReader(
        StorageProvider storageProvider,
        FormatReader reader,
        ExternalSourceCacheService cacheService,
        Executor metadataReadExecutor,
        int concurrency
    ) {
        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of("csv", ".csv"));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", stubStorageProviderFactory(storageProvider));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of("csv", (s, bf) -> reader);
            }
        };
        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceModule module = new DataSourceModule(
            plugins,
            DataSourceCapabilities.build(plugins),
            Settings.EMPTY,
            blockFactory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false
        );
        return new ExternalSourceResolver(metadataReadExecutor, module, Settings.EMPTY, cacheService, null, concurrency, null);
    }

    /**
     * {@code {reads, schema_cache.count, schema_cache.weight_bytes, metadata_files_resolved, schema_fan_out.refused}}
     * after one resolve of the three-file fixture (three ndjson files, no row counts, so a dead fold) at the given
     * cache size; the last two are read from the node meter registry. The weight is what lets a caller derive the real boundary instead of
     * guessing at it; see {@link #testTheStopFiresOnlyOnceTheSchemaBudgetIsExceeded}.
     */
    private long[] gatherStatsWithCacheBytes(long cacheBytes) throws Exception {
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(ndCacheSettings(cacheBytes))) {
            AtomicInteger reads = new AtomicInteger();
            RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
            assertNotNull(
                soleResolvedSource(resolveNd(ndResolver(cacheService, null, Map.of(), reads, meterRegistry)).actionGet(), ND_GLOB)
            );
            Map<String, Object> stats = cacheService.usageStats();
            List<Measurement> resolved = ndFilesResolved(meterRegistry);
            assertThat("one gather, one sample", resolved, hasSize(1));
            return new long[] {
                reads.get(),
                ((Number) stats.get("schema_cache.count")).longValue(),
                ((Number) stats.get("schema_cache.weight_bytes")).longValue(),
                resolved.get(0).getLong(),
                ndFanOutRefusals(meterRegistry) };
        }
    }

    /** The schema-cache weight of one file of the fixture, read back from an admitted gather. */
    private long ndEntryBytes() throws Exception {
        long[] probe = gatherStatsWithCacheBytes(1024L * 1024L);
        return probe[2] / probe[1];
    }

    private static final String ND_GLOB = "s3://bucket/nd/*.ndjson";
    private static final List<String> ND_FILES = List.of("s3://bucket/nd/a.ndjson", "s3://bucket/nd/b.ndjson", "s3://bucket/nd/c.ndjson");

    private static Settings ndCacheSettings(long cacheBytes) {
        return Settings.builder()
            .put("esql.external.cache.size", cacheBytes + "b")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();
    }

    /** A resolver over {@link #ND_FILES}, ndjson files of one long column, {@code unreadable} (if any) failing its metadata read. */
    private ExternalSourceResolver ndResolver(
        ExternalSourceCacheService cacheService,
        @Nullable String unreadable,
        Map<String, Long> rowCounts,
        AtomicInteger reads,
        MeterRegistry meterRegistry
    ) {
        List<DatasetField> schema = List.of(attr("x", DataType.LONG));
        Map<String, List<DatasetField>> schemas = Map.of(ND_FILES.get(0), schema, ND_FILES.get(1), schema, ND_FILES.get(2), schema);
        List<StorageEntry> listing = List.of(entry(ND_FILES.get(0), 100), entry(ND_FILES.get(1), 200), entry(ND_FILES.get(2), 300));
        StubStorageProvider provider = new StubStorageProvider(Map.of("s3://bucket/nd/", listing), schemas);
        Map<String, List<DatasetField>> readable = new HashMap<>(schemas);
        readable.remove(unreadable);
        return ndjsonPromiseResolver(provider, readable, rowCounts, cacheService, reads, meterRegistry);
    }

    private PlainActionFuture<ExternalSourceResolution> resolveNd(ExternalSourceResolver resolver) {
        return resolveNd(resolver, FormatReader.SchemaResolution.FIRST_FILE_WINS);
    }

    private PlainActionFuture<ExternalSourceResolution> resolveNd(ExternalSourceResolver resolver, FormatReader.SchemaResolution mode) {
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(ND_GLOB), Map.of(ND_GLOB, new HashMap<>(configFor(mode))), null, null, Set.of(ND_GLOB), future);
        return future;
    }

    private static List<Measurement> ndFilesResolved(RecordingMeterRegistry meterRegistry) {
        return meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.DISCOVERY_METADATA_FILES_RESOLVED);
    }

    private static long ndFanOutRefusals(RecordingMeterRegistry meterRegistry) {
        return meterRegistry.getRecorder()
            .getMeasurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.DISCOVERY_SCHEMA_FAN_OUT_REFUSED_TOTAL)
            .stream()
            .mapToLong(Measurement::getLong)
            .sum();
    }

    /**
     * The stop decision across every schema resolution and every error policy — nine cells, because the two axes
     * that broke this change are the two nobody varied. A refused budget and a dead fold hold throughout, so the
     * only thing moving is the pair under test.
     * <p>
     * {@code UNION_BY_NAME} and {@code STRICT} resolve through the reconciliation rail, which needs every file's
     * schema whatever the fold is doing, so no error policy can make them stop. On {@code FIRST_FILE_WINS} only
     * {@code skip_row} forces a full read, because only it strips the unread files' row counts at commit and so
     * would leave the dataset-aggregate promise unfulfillable.
     * <p>
     * Three files separate stopping after the anchor from reading every file (1 vs 3). Both the reconciliation
     * rail and a complete {@code first_file_wins} fan-out (which reuses the anchor for slot 0) read each of the
     * 3 files once; a pre-sized stop after the anchor reads 1.
     */
    public void testStopDecisionAcrossSchemaResolutionsAndErrorPolicies() throws Exception {
        for (FormatReader.SchemaResolution resolution : FormatReader.SchemaResolution.values()) {
            for (String errorMode : List.of("fail_fast", "skip_row", "null_field")) {
                int reads = gatherReadsFor(resolution, errorMode);
                String cell = resolution + "/" + errorMode;
                if (resolution != FormatReader.SchemaResolution.FIRST_FILE_WINS) {
                    assertEquals(cell + ": the reconciliation rail reads every file and never stops", 3, reads);
                } else if (errorMode.equals("skip_row")) {
                    assertEquals(cell + ": skip_row strips the unread counts, so the fan-out must complete", 3, reads);
                } else {
                    assertEquals(cell + ": nothing left to buy, so stop after the anchor", 1, reads);
                }
            }
        }
    }

    /** One cell of the matrix: three ndjson files, no row counts (dead fold), 1 kb cache (refusing budget). */
    private int gatherReadsFor(FormatReader.SchemaResolution resolution, String errorMode) throws Exception {
        Settings tinyCache = Settings.builder()
            .put("esql.external.cache.size", "1kb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(tinyCache)) {
            String glob = "s3://bucket/nd/*.ndjson";
            String pathA = "s3://bucket/nd/a.ndjson";
            String pathB = "s3://bucket/nd/b.ndjson";
            String pathC = "s3://bucket/nd/c.ndjson";
            List<DatasetField> schema = List.of(attr("x", DataType.LONG));
            Map<String, List<DatasetField>> schemas = Map.of(pathA, schema, pathB, schema, pathC, schema);
            List<StorageEntry> listing = List.of(entry(pathA, 100), entry(pathB, 200), entry(pathC, 300));
            StubStorageProvider provider = new StubStorageProvider(Map.of("s3://bucket/nd/", listing), schemas);
            AtomicInteger metadataReads = new AtomicInteger();
            ExternalSourceResolver resolver = ndjsonPromiseResolver(provider, schemas, Map.of(), cacheService, metadataReads);

            Map<String, Object> config = new HashMap<>(configFor(resolution));
            config.put(ErrorPolicy.CONFIG_ERROR_MODE, errorMode);

            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(glob), Map.of(glob, config), null, null, Set.of(glob), future);
            assertNotNull(soleResolvedSource(future.actionGet(), glob));
            return metadataReads.get();
        }
    }

    /**
     * Under any non-strict error policy a committed row count is a survivor count, so the files a cut-short
     * gather leaves the dataset-aggregate promise unfulfillable and every warm {@code COUNT(*)} re-scans — worse
     * than the reads the stop saves. The gather must keep reading wherever a promise is at stake, even though the
     * fold is dead and the budget refuses. Reported on the PR by a reviewer who reproduced it end to end.
     */
    public void testGatherKeepsReadingUnderNonStrictPoliciesWhenAPromiseIsAtStake() throws Exception {
        // skip_row drops whole rows, so the unread files' counts are stripped and the gather must read them all
        // (anchor reused for slot 0 + remaining sibling = 2).
        assertGatherReadsUnder("skip_row", 2);
        // null_field nulls the cell and keeps the row, so the count stays trustworthy and the pre-sized stop halts
        // at the anchor. This is the control: it keeps the guard scoped to the policy that actually strips, rather
        // than to leniency.
        assertGatherReadsUnder("null_field", 1);
    }

    private void assertGatherReadsUnder(String errorMode, int expectedReads) throws Exception {
        Settings tinyCache = Settings.builder()
            .put("esql.external.cache.size", "1kb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(tinyCache)) {
            String glob = "s3://bucket/nd/*.ndjson";
            String pathA = "s3://bucket/nd/a.ndjson";
            String pathB = "s3://bucket/nd/b.ndjson";
            List<DatasetField> schema = List.of(attr("x", DataType.LONG));
            Map<String, List<DatasetField>> schemas = Map.of(pathA, schema, pathB, schema);
            List<StorageEntry> listing = List.of(entry(pathA, 100), entry(pathB, 200));
            StubStorageProvider provider = new StubStorageProvider(Map.of("s3://bucket/nd/", listing), schemas);
            AtomicInteger metadataReads = new AtomicInteger();
            // No row counts: the fold dies on the first file. The 1 kb budget refuses every entry. Without the
            // promise guard both conditions hold and the gather would stop at the sizing read.
            ExternalSourceResolver resolver = ndjsonPromiseResolver(provider, schemas, Map.of(), cacheService, metadataReads);

            Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
            config.put(ErrorPolicy.CONFIG_ERROR_MODE, errorMode);

            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(glob), Map.of(glob, config), null, null, Set.of(glob), future);
            assertNotNull(soleResolvedSource(future.actionGet(), glob));

            assertEquals(errorMode + ": wrong read count for this error policy", expectedReads, metadataReads.get());
        }
    }

    /**
     * {@code formatConfigIdentity} mints a configured reader only to read {@code identity()}.
     * That remint must close; the registry prototype must not.
     */
    public void testFormatConfigIdentityClosesConfiguredRemint() {
        AtomicInteger prototypeCloses = new AtomicInteger();
        AtomicInteger remintCloses = new AtomicInteger();
        ExternalSourceResolver resolver = createResolverWithReader(
            new CountingStorageProvider(Map.of(), Map.of()),
            new RemintingStubFormatReader(Map.of(), prototypeCloses, remintCloses, false),
            null
        );
        String identity = resolver.formatConfigIdentity("file.parquet", Map.of("schema_max_fields", "10"));
        assertFalse("configured identity should fold the consumed key", identity.isEmpty());
        assertEquals(1, remintCloses.get());
        assertEquals(0, prototypeCloses.get());
    }

    /**
     * A cut-short gather forwards read configs only for the files it reached, and the promise is registered on
     * that partial map. The map is why: a cacheable text dataset whose schema budget refuses every entry has no
     * per-file warm rail, so the memoized dataset aggregate is its only metadata-served COUNT(*). An unrecorded
     * path falls back to the config-level check; suppressing the promise instead would cost every warm query a
     * re-scan. Reinstating a completeness guard in front of the registration fails here.
     */
    public void testPromiseIsRegisteredOnAPartialPerPathMap() {
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver resolver = datasetGateResolver(cacheService);
            String pathA = "s3://bucket/data/a.ndjson";
            String pathB = "s3://bucket/data/b.ndjson";
            SourceMetadata referenceMeta = new SimpleSourceMetadata(List.of(), "ndjson", pathA);
            FileList listing = GlobExpander.fileListOf(List.of(entry(pathA, 100), entry(pathB, 200)), "s3://bucket/data/*.ndjson");
            DatasetAggregateKey key = resolver.datasetAggregateKey(listing, "", "", Map.of());
            assertNotNull(key);
            String promised = ReadConfigFingerprint.of(List.of(attr("x", DataType.LONG)), DeclaredReadSpec.NONE);

            // Only pathA recorded: the shape a gather leaves when it stops after the file that killed the fold.
            resolver.applyDatasetAggregate(
                new HashMap<>(Map.of(pathA, promised)),
                new ExternalSourceResolver.DatasetAggregatePrefetch(key, null),
                null,
                listing,
                referenceMeta,
                Map.of()
            );

            String fingerprint = resolver.formatConfigIdentity(listing.path(0).objectName(), Map.of());
            cacheService.reconcileSourceStatsFromContributions(
                Map.of(
                    pathA,
                    List.of(promiseContribution(fingerprint, promised, 40L)),
                    pathB,
                    List.of(promiseContribution(fingerprint, promised, 60L))
                )
            );
            Map<String, Object> aggregate = cacheService.getDatasetAggregate(key);
            assertNotNull("a partial per-path map must still register the promise", aggregate);
            assertEquals(100L, ((Number) aggregate.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
        }
    }

    /**
     * The wiring the per-path read-configuration gate stands on: a multi-file resolve must record each file's
     * stamped resolved read configuration and forward the per-path map into the dataset-aggregate promise. The
     * cache-side gate only checks what a promise CARRIES — a rail that forwards an empty map leaves the gate to
     * its documented per-path fallback (the config-level check alone), and a glob's promise could then be
     * fulfilled by counts harvested under a DIFFERENT resolved read configuration: a declared glob handed the
     * sum of an inferred read's counts, a wrong {@code COUNT(*)}. Driven through the full resolve on both
     * multi-file rails (FIRST_FILE_WINS collects during the stats gather; the reconciliation rail collects from
     * its own per-file metadata walk), with one file's statistics missing so the per-file merge stays incomplete
     * and the resolve must register the promise. The matching-shape serve is the positive control that keeps the
     * refusal from passing vacuously on a broken identity (wrong key, mtime, or config fingerprint).
     */
    public void testMultiFileRailsForwardPerPathReadConfigsIntoTheDatasetAggregatePromise() throws Exception {
        for (FormatReader.SchemaResolution strategy : List.of(
            FormatReader.SchemaResolution.FIRST_FILE_WINS,
            FormatReader.SchemaResolution.UNION_BY_NAME
        )) {
            try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
                String glob = "s3://bucket/nd/*.ndjson";
                String pathA = "s3://bucket/nd/a.ndjson";
                String pathB = "s3://bucket/nd/b.ndjson";
                List<DatasetField> schema = List.of(attr("x", DataType.LONG));
                Map<String, List<DatasetField>> schemas = Map.of(pathA, schema, pathB, schema);
                List<StorageEntry> listing = List.of(entry(pathA, 100), entry(pathB, 200));
                StubStorageProvider provider = new StubStorageProvider(Map.of("s3://bucket/nd/", listing), schemas);
                // b.ndjson has no row count: the per-file merge stays incomplete, forcing the resolve onto the
                // promise-registration path this test pins.
                ExternalSourceResolver resolver = ndjsonPromiseResolver(provider, schemas, Map.of(pathA, 40L), cacheService);

                Map<String, Object> config = configFor(strategy);
                PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
                resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>(config)), null, null, Set.of(glob), future);
                ExternalSourceResolution resolution = future.actionGet();
                assertEquals(
                    "[" + strategy + "] an incomplete per-file merge must mark stats partial (the promise-registration path)",
                    Boolean.TRUE,
                    soleResolvedSource(resolution, glob).metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL)
                );

                // Resolve stamps the inferred format onto config so unrecognized listed objects still use
                // the dataset reader. Lookup keys must use that same map.
                Map<String, Object> effectiveConfig = new HashMap<>(config);
                effectiveConfig.put(FormatNameResolver.CONFIG_FORMAT, "ndjson");
                DatasetAggregateKey key = resolver.datasetAggregateKey(GlobExpander.fileListOf(listing, glob), "", "", effectiveConfig);
                assertNotNull("[" + strategy + "] the resolve must have minted a dataset key", key);
                // Derived the one way production derives it, by asking the reader. Computing it a second way here
                // would let the two drift and the test would pass while the warm path was dead.
                String fingerprint = resolver.formatConfigIdentity(
                    GlobExpander.fileListOf(listing, glob).path(0).objectName(),
                    effectiveConfig
                );

                // Counts harvested under a different resolved read configuration measured a different set of rows;
                // summing them for this dataset would be a wrong COUNT(*). Mtime and config fingerprint both match
                // on purpose — only the per-path map the resolve forwarded can refuse these contributions.
                cacheService.reconcileSourceStatsFromContributions(
                    Map.of(
                        pathA,
                        List.of(promiseContribution(fingerprint, "foreign-read", 40L)),
                        pathB,
                        List.of(promiseContribution(fingerprint, "foreign-read", 60L))
                    )
                );
                assertNull(
                    "["
                        + strategy
                        + "] the promise must refuse counts from a foreign read configuration — an empty "
                        + "forwarded per-path map would accept them through the config-level fallback",
                    cacheService.getDatasetAggregate(key)
                );

                // Positive control: contributions carrying the fingerprint the resolve stamped fulfill the promise,
                // proving the refusal above discriminated on the read configuration rather than on a broken
                // key/mtime/config identity.
                String promised = ReadConfigFingerprint.of(schema, DeclaredReadSpec.NONE);
                cacheService.reconcileSourceStatsFromContributions(
                    Map.of(
                        pathA,
                        List.of(promiseContribution(fingerprint, promised, 40L)),
                        pathB,
                        List.of(promiseContribution(fingerprint, promised, 60L))
                    )
                );
                Map<String, Object> aggregate = cacheService.getDatasetAggregate(key);
                assertNotNull("[" + strategy + "] matching-shape contributions must fulfill the promise", aggregate);
                assertEquals(100L, ((Number) aggregate.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
            }
        }
    }

    /** A whole-file scan contribution at the listing's mtime ({@code Instant.EPOCH}), carrying an explicit read configuration. */
    private static Map<String, Object> promiseContribution(String configFingerprint, String readConfig, long rowCount) {
        Map<String, Object> contribution = new LinkedHashMap<>();
        contribution.put(ExternalStats.MTIME_MILLIS_KEY, 0L);
        contribution.put(ExternalStats.CONFIG_FINGERPRINT_KEY, configFingerprint);
        contribution.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, readConfig);
        contribution.put(SourceStatisticsSerializer.STATS_ROW_COUNT, rowCount);
        return contribution;
    }

    /**
     * Resolver over a stub ndjson reader with storage, for full multi-file resolves that must reach the
     * dataset-aggregate promise: the text contract (absent column stats safe-miss) is what lets the dataset key
     * mint at all, and the per-file metadata must report {@code sourceType() == "ndjson"} because the inferred
     * read-config stamp skips FILE_TYPED_FORMATS — a parquet-labelled stub would leave every file unstamped and
     * the promise's per-path map empty, indistinguishable from the missing wiring this suite exists to catch.
     */
    private ExternalSourceResolver ndjsonPromiseResolver(
        StorageProvider storageProvider,
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, Long> rowCountsByPath,
        ExternalSourceCacheService cacheService
    ) {
        return ndjsonPromiseResolver(storageProvider, schemasByPath, rowCountsByPath, cacheService, null);
    }

    private ExternalSourceResolver ndjsonPromiseResolver(
        StorageProvider storageProvider,
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, Long> rowCountsByPath,
        ExternalSourceCacheService cacheService,
        AtomicInteger metadataReadCounter
    ) {
        return ndjsonPromiseResolver(storageProvider, schemasByPath, rowCountsByPath, cacheService, metadataReadCounter, null);
    }

    private ExternalSourceResolver ndjsonPromiseResolver(
        StorageProvider storageProvider,
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, Long> rowCountsByPath,
        ExternalSourceCacheService cacheService,
        AtomicInteger metadataReadCounter,
        @Nullable MeterRegistry meterRegistry
    ) {
        StubFormatReaderWithStats reader = new StubFormatReaderWithStats(schemasByPath, rowCountsByPath, metadataReadCounter) {
            @Override
            public String formatName() {
                return "ndjson";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".ndjson");
            }

            @Override
            public AggregatePushdownSupport aggregatePushdownSupport() {
                return new TextAggregatePushdownSupport();
            }

            @Override
            public SourceMetadata metadata(StorageObject object) {
                SourceMetadata inner = super.metadata(object);
                return new SourceMetadata() {
                    @Override
                    public List<DatasetField> schema() {
                        return inner.schema();
                    }

                    @Override
                    public String sourceType() {
                        return "ndjson";
                    }

                    @Override
                    public String location() {
                        return inner.location();
                    }

                    @Override
                    public Optional<SourceStatistics> statistics() {
                        return inner.statistics();
                    }
                };
            }
        };
        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of("ndjson", ".ndjson"));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", stubStorageProviderFactory(storageProvider));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of("ndjson", (s, bf) -> reader);
            }
        };
        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceCapabilities capabilities = DataSourceCapabilities.build(plugins);
        DataSourceModule module = new DataSourceModule(
            plugins,
            capabilities,
            Settings.EMPTY,
            blockFactory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false,
            null,
            null,
            null,
            meterRegistry
        );
        return new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module, Settings.EMPTY, cacheService);
    }

    /** Shared parquet+ndjson+csv module for the dataset-aggregate gate tests; see {@link TextAggregatePushdownSupport}. */
    private ExternalSourceResolver datasetGateResolver(ExternalSourceCacheService cacheService) {
        StubFormatReaderWithStats footerReader = new StubFormatReaderWithStats(Map.of(), Map.of()) {
            @Override
            public List<String> fileExtensions() {
                return List.of(".parquet", ".parq");
            }

            @Override
            public boolean supportsWholeFileCompression() {
                return false;
            }
        };
        // Same stub, but named ndjson and declaring the text contract: an absent column stat safe-misses
        // to a re-scan. formatName() must round-trip through the registry back to THIS reader — the gate
        // resolves reader -> formatName -> findByName, exactly like the read path.
        StubFormatReaderWithStats textReader = new StubFormatReaderWithStats(Map.of(), Map.of()) {
            @Override
            public String formatName() {
                return "ndjson";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".ndjson");
            }

            @Override
            public AggregatePushdownSupport aggregatePushdownSupport() {
                return new TextAggregatePushdownSupport();
            }
        };
        StubFormatReaderWithStats csvReader = new StubFormatReaderWithStats(Map.of(), Map.of()) {
            @Override
            public String formatName() {
                return "csv";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".csv");
            }

            @Override
            public AggregatePushdownSupport aggregatePushdownSupport() {
                return new TextAggregatePushdownSupport();
            }
        };
        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(
                    new FormatSpec("parquet", Set.of(".parquet", ".parq"), Set.of(), null),
                    FormatSpec.of("ndjson", ".ndjson"),
                    FormatSpec.of("csv", ".csv")
                );
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of("parquet", (s, bf) -> footerReader, "ndjson", (s, bf) -> textReader, "csv", (s, bf) -> csvReader);
            }

            @Override
            public List<DecompressionCodec> decompressionCodecs(Settings settings) {
                return List.of(new DecompressionCodec() {
                    @Override
                    public String name() {
                        return "gzip";
                    }

                    @Override
                    public List<String> extensions() {
                        return List.of(".gz");
                    }

                    @Override
                    public InputStream decompress(InputStream raw) {
                        return raw;
                    }
                });
            }
        };
        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceModule module = new DataSourceModule(
            plugins,
            DataSourceCapabilities.build(plugins),
            Settings.EMPTY,
            blockFactory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false
        );
        return new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module, Settings.EMPTY, cacheService);
    }

    // ===== GenericFileList threading tests =====

    public void testMultiFileResolutionReturnsGenericFileList() throws Exception {
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/a.parquet", schema);
        schemasByPath.put("s3://bucket/data/b.parquet", schema);

        List<StorageEntry> entries = List.of(entry("s3://bucket/data/a.parquet", 100), entry("s3://bucket/data/b.parquet", 200));

        ExternalSourceResolution resolution = resolveMultiFile("s3://bucket/data/*.parquet", schemasByPath, entries);

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/*.parquet");
        assertNotNull(resolved);
        FileList fileList = resolved.fileList();
        assertTrue(fileList.isResolved());
        assertEquals(2, fileList.fileCount());
        assertEquals("s3://bucket/data/a.parquet", fileList.path(0).toString());
        assertEquals("s3://bucket/data/b.parquet", fileList.path(1).toString());
    }

    public void testMultiFileResolutionPreservesOriginalPattern() throws Exception {
        List<DatasetField> schema = List.of(attr("col", DataType.KEYWORD));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/dir/x.parquet", schema);

        ExternalSourceResolution resolution = resolveMultiFile(
            "s3://bucket/dir/*.parquet",
            schemasByPath,
            List.of(entry("s3://bucket/dir/x.parquet", 50))
        );

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/dir/*.parquet");
        assertNotNull(resolved);
        assertEquals("s3://bucket/dir/*.parquet", resolved.fileList().originalPattern());
    }

    public void testGlobNoMatchThrows() {
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();

        Exception e = expectThrows(RuntimeException.class, () -> resolveMultiFile("s3://bucket/data/*.parquet", schemasByPath, List.of()));
        assertTrue(e.getMessage().contains("Glob pattern matched no files"));
    }

    // ===== Cancellation =====

    /**
     * A multi-file resolve must abort with {@link TaskCancelledException} when the originating query is
     * cancelled mid-flight, and must stop reading further per-file footers rather than scanning the whole
     * glob. The resolver runs on the DIRECT executor here, so footer reads happen sequentially and the
     * cancellation flag (flipped after a couple of reads) deterministically short-circuits the rest.
     * <p>
     * Also pins the drain's cancellation raise: the stub publishes no statistics, so the fold dies on the first
     * file and the gather reaches the drain rather than the per-read check.
     */
    public void testMultiFileResolveCancellationStopsReadingFooters() {
        int fileCount = 5;
        int cancelAfter = 2;
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < fileCount; i++) {
            String path = "s3://bucket/data/f" + i + ".parquet";
            schemasByPath.put(path, schema);
            listing.add(entry(path, 100 + i));
        }

        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
        listingsByPrefix.put(StoragePath.of("s3://bucket/data/*.parquet").patternPrefix().toString(), listing);

        AtomicInteger reads = new AtomicInteger(0);
        // Flip cancellation once a couple of footers have been read.
        BooleanSupplier isCancelled = () -> reads.get() >= cancelAfter;

        ExternalSourceResolver resolver = createResolverWithCancellation(schemasByPath, listingsByPrefix, isCancelled, reads);
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of("s3://bucket/data/*.parquet"), Map.of(), future);

        // Cancellation surfaces unwrapped (not wrapped in a generic "Failed to resolve external source").
        expectThrows(TaskCancelledException.class, future::actionGet);
        assertThat(
            "cancellation must stop the resolver before reading every footer; read " + reads.get() + " of " + fileCount,
            reads.get(),
            lessThan(fileCount)
        );
    }

    /**
     * A query already cancelled before resolution starts must perform no footer reads at all: the early
     * cancellation check at the top of {@code resolveSource} aborts before glob expansion, cache listing, or
     * any footer read. Surfaces as {@link TaskCancelledException} with a footer read count of exactly zero.
     */
    public void testResolveCancelledUpFrontReadsNoFooters() {
        int fileCount = 4;
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < fileCount; i++) {
            String path = "s3://bucket/data/f" + i + ".parquet";
            schemasByPath.put(path, schema);
            listing.add(entry(path, 100 + i));
        }

        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
        listingsByPrefix.put(StoragePath.of("s3://bucket/data/*.parquet").patternPrefix().toString(), listing);

        AtomicInteger reads = new AtomicInteger(0);
        ExternalSourceResolver resolver = createResolverWithCancellation(schemasByPath, listingsByPrefix, () -> true, reads);
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of("s3://bucket/data/*.parquet"), Map.of(), future);

        expectThrows(TaskCancelledException.class, future::actionGet);
        assertEquals("a query cancelled before resolution must read zero footers", 0, reads.get());
    }

    /**
     * Cancellation observed while reading a footer on the cacheable FIRST_FILE_WINS stats path must surface as
     * {@link TaskCancelledException}, not be masked as a partial-stats result. The schema cache wraps loader
     * failures in an {@code ExecutionException}, so the resolver cannot rely on the exception type alone — it
     * re-checks cancellation in its partial-stats fallback. Here the format reader flips the cancellation flag
     * and fails the second file's footer read; the resolve must abort with {@code TaskCancelledException} rather
     * than complete with partial (anchor-only) stats.
     */
    public void testCachedMultiFileResolveSurfacesCancellationObservedMidRead() throws Exception {
        int fileCount = 2;
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        Map<String, Long> rowCountsByPath = new HashMap<>();
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < fileCount; i++) {
            String path = "s3://bucket/data/f" + i + ".parquet";
            schemasByPath.put(path, schema);
            rowCountsByPath.put(path, 10L);
            listing.add(entry(path, 100 + i));
        }

        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
        listingsByPrefix.put(StoragePath.of("s3://bucket/data/*.parquet").patternPrefix().toString(), listing);

        AtomicInteger reads = new AtomicInteger(0);
        AtomicBoolean cancelled = new AtomicBoolean(false);
        // The first listed file (f0, after FFW list+asc on a lex LIST) is the anchor; f1 is therefore only read
        // inside the aggregate loop. Fail
        // f1's footer read with the query already flipped to cancelled, simulating a read that aborts because the
        // client cancelled mid-flight — exercising the partial-stats fallback's cancellation re-check.
        String failOnPathSuffix = "f1.parquet";

        Settings cacheSettings = Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheSettings)) {
            ExternalSourceResolver resolver = createCachedResolverFailingMidRead(
                schemasByPath,
                rowCountsByPath,
                listingsByPrefix,
                cacheService,
                cancelled,
                reads,
                failOnPathSuffix
            );
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(
                resolver,
                List.of("s3://bucket/data/*.parquet"),
                Map.of("s3://bucket/data/*.parquet", new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS))),
                future
            );

            // Without the cancellation re-check the wrapped failure would degrade to partial stats and the resolve
            // would succeed; instead it must surface cancellation.
            expectThrows(TaskCancelledException.class, future::actionGet);
            assertTrue("the failing footer read must have flipped the query to cancelled", cancelled.get());
        }
    }

    /**
     * Cancellation observed while reading the FIRST_FILE_WINS anchor footer (before the per-file aggregate loop is
     * even reached) must surface as {@link TaskCancelledException}, not as a generic resolution error. The anchor
     * read happens outside the aggregate loop and the cache wraps the failure in an {@code ExecutionException}, so
     * the resolver re-checks cancellation in its failure path. Here the format reader fails the anchor (first listed)
     * file's footer read with the query already flipped to cancelled.
     */
    public void testCachedMultiFileResolveSurfacesCancellationDuringAnchorRead() throws Exception {
        int fileCount = 2;
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        Map<String, Long> rowCountsByPath = new HashMap<>();
        List<StorageEntry> listing = new ArrayList<>();
        for (int i = 0; i < fileCount; i++) {
            String path = "s3://bucket/data/f" + i + ".parquet";
            schemasByPath.put(path, schema);
            rowCountsByPath.put(path, 10L);
            listing.add(entry(path, 100 + i));
        }

        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
        listingsByPrefix.put(StoragePath.of("s3://bucket/data/*.parquet").patternPrefix().toString(), listing);

        AtomicInteger reads = new AtomicInteger(0);
        AtomicBoolean cancelled = new AtomicBoolean(false);
        // f0 is the first listed file, hence the FFW anchor read that runs before the aggregate loop.
        String failOnPathSuffix = "f0.parquet";

        Settings cacheSettings = Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheSettings)) {
            ExternalSourceResolver resolver = createCachedResolverFailingMidRead(
                schemasByPath,
                rowCountsByPath,
                listingsByPrefix,
                cacheService,
                cancelled,
                reads,
                failOnPathSuffix
            );
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(
                resolver,
                List.of("s3://bucket/data/*.parquet"),
                Map.of("s3://bucket/data/*.parquet", new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS))),
                future
            );

            expectThrows(TaskCancelledException.class, future::actionGet);
            assertTrue("the failing anchor read must have flipped the query to cancelled", cancelled.get());
        }
    }

    // ===== Single-file resolution returns a resolved singleton FileList =====

    public void testSingleFileResolutionReturnsResolvedSingletonFileList() throws Exception {
        List<DatasetField> schema = List.of(attr("id", DataType.LONG));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/single.parquet", schema);

        ExternalSourceResolution resolution = resolveSingleFile("s3://bucket/data/single.parquet", schemasByPath);

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/single.parquet");
        assertNotNull(resolved);
        FileList fileList = resolved.fileList();
        assertTrue(fileList.isResolved());
        assertEquals(1, fileList.fileCount());
        assertEquals("s3://bucket/data/single.parquet", fileList.path(0).toString());
        assertEquals(0L, fileList.size(0));
    }

    /**
     * Single-file resolution must populate a one-entry schemaMap with the metadata schema and an
     * identity ColumnMapping, mirroring the multi-file FFW case. Closest-layer assertion that the
     * single-file path is not an elision — downstream readers honor readSchema uniformly across
     * single-file and multi-file queries.
     */
    public void testSingleFileResolutionPopulatesSchemaMap() throws Exception {
        List<DatasetField> schema = List.of(attr("col0", DataType.KEYWORD), attr("col1", DataType.INTEGER));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/single.parquet", schema);

        ExternalSourceResolution resolution = resolveSingleFile("s3://bucket/data/single.parquet", schemasByPath);

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/single.parquet");
        assertNotNull(resolved);
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = resolved.schemaMap();
        assertEquals("single-file schemaMap must have exactly one entry", 1, schemaMap.size());
        SchemaReconciliation.FileSchemaInfo info = schemaMap.values().iterator().next();
        assertEquals("fileSchema must equal metadata schema verbatim", schema, info.fileSchema().attributes());
        ColumnMapping mapping = info.mapping();
        assertNotNull("single-file entry carries an identity ColumnMapping", mapping);
        assertTrue("single-file mapping is identity", mapping.isIdentity());
        assertEquals("identity mapping matches schema width", new ColumnMapping(identityIndex(schema.size()), null), mapping);
    }

    // ===== Single-file partition detection =====

    public void testSingleFileHiveDetectionBindsPartitionColumns() throws Exception {
        String path = "s3://bucket/data/year=2024/month=01/file.parquet";
        List<DatasetField> schema = List.of(attr("value", DataType.DOUBLE));
        Map<String, List<DatasetField>> schemasByPath = Map.of(path, schema);

        ExternalSourceResolution resolution = resolveSingleFileWithConfig(path, schemasByPath, Map.of("partition_detection", "hive"));
        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, path);
        assertNotNull(resolved);
        FileList fileList = resolved.fileList();
        assertTrue(fileList.isResolved());
        assertEquals(1, fileList.fileCount());
        assertNotNull(fileList.partitionMetadata());
        assertEquals(Set.of("year", "month"), fileList.partitionMetadata().partitionColumns().keySet());

        List<DatasetField> resolvedSchema = resolved.metadata().schema();
        assertEquals(3, resolvedSchema.size());
        assertEquals("value", resolvedSchema.get(0).name());
        assertEquals("year", resolvedSchema.get(1).name());
        assertEquals("month", resolvedSchema.get(2).name());
        assertEquals(DataType.INTEGER, resolvedSchema.get(1).dataType());
        assertEquals(DataType.INTEGER, resolvedSchema.get(2).dataType());
    }

    public void testSingleFileTemplateDetectionBindsPartitionColumns() throws Exception {
        String path = "s3://bucket/data/2024/01/file.parquet";
        List<DatasetField> schema = List.of(attr("value", DataType.DOUBLE));
        Map<String, List<DatasetField>> schemasByPath = Map.of(path, schema);
        Map<String, Object> config = Map.of("partition_detection", "template", "partition_path", "{year}/{month}");

        ExternalSourceResolution resolution = resolveSingleFileWithConfig(path, schemasByPath, config);
        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, path);
        assertNotNull(resolved);
        FileList fileList = resolved.fileList();
        assertTrue(fileList.isResolved());
        assertEquals(1, fileList.fileCount());
        assertNotNull(fileList.partitionMetadata());
        assertEquals(Set.of("year", "month"), fileList.partitionMetadata().partitionColumns().keySet());

        List<DatasetField> resolvedSchema = resolved.metadata().schema();
        assertEquals(3, resolvedSchema.size());
        assertEquals("value", resolvedSchema.get(0).name());
        assertEquals("year", resolvedSchema.get(1).name());
        assertEquals("month", resolvedSchema.get(2).name());
    }

    public void testSingleFileAutoDetectionBindsHivePartitionColumns() throws Exception {
        String path = "s3://bucket/data/year=2024/month=01/file.parquet";
        List<DatasetField> schema = List.of(attr("value", DataType.DOUBLE));
        Map<String, List<DatasetField>> schemasByPath = Map.of(path, schema);

        ExternalSourceResolution resolution = resolveSingleFile(path, schemasByPath);
        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, path);
        assertNotNull(resolved);
        FileList fileList = resolved.fileList();
        assertTrue(fileList.isResolved());
        assertEquals(1, fileList.fileCount());
        assertNotNull(fileList.partitionMetadata());
        assertEquals(Set.of("year", "month"), fileList.partitionMetadata().partitionColumns().keySet());

        List<DatasetField> resolvedSchema = resolved.metadata().schema();
        assertEquals(3, resolvedSchema.size());
        assertEquals("value", resolvedSchema.get(0).name());
        assertEquals("year", resolvedSchema.get(1).name());
        assertEquals("month", resolvedSchema.get(2).name());
    }

    public void testSingleFileNoneDetectionOmitsPartitionColumns() throws Exception {
        String path = "s3://bucket/data/year=2024/month=01/file.parquet";
        List<DatasetField> schema = List.of(attr("value", DataType.DOUBLE));
        Map<String, List<DatasetField>> schemasByPath = Map.of(path, schema);

        ExternalSourceResolution resolution = resolveSingleFileWithConfig(path, schemasByPath, Map.of("partition_detection", "none"));
        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, path);
        assertNotNull(resolved);
        FileList fileList = resolved.fileList();
        assertTrue(fileList.isResolved());
        assertEquals(1, fileList.fileCount());
        PartitionMetadata metadata = fileList.partitionMetadata();
        assertTrue(metadata == null || metadata.isEmpty());
        List<DatasetField> resolvedSchema = resolved.metadata().schema();
        assertEquals(1, resolvedSchema.size());
        assertEquals("value", resolvedSchema.get(0).name());
    }

    public void testSingleFileGlobAndCommaAgreeOnPartitionColumns() throws Exception {
        String file1 = "s3://bucket/data/year=2024/month=01/file.parquet";
        String file2 = "s3://bucket/data/year=2024/month=01/other.parquet";
        String glob = "s3://bucket/data/year=2024/month=01/*.parquet";
        String comma = file1 + "," + file2;
        List<DatasetField> schema = List.of(attr("value", DataType.DOUBLE));
        Map<String, List<DatasetField>> schemasByPath = Map.of(file1, schema, file2, schema);
        List<StorageEntry> listing = List.of(entry(file1, 100), entry(file2, 200));

        ExternalSourceResolution concrete = resolveSingleFile(file1, Map.of(file1, schema));
        ExternalSourceResolution globResolution = resolveMultiFile(glob, schemasByPath, listing);
        ExternalSourceResolution commaResolution = resolveResourceWithConfig(comma, schemasByPath, Map.of(), Map.of());

        Set<String> expected = Set.of("value", "year", "month");
        assertEquals(expected, columnNames(soleResolvedSource(concrete, file1).metadata().schema()));
        assertEquals(expected, columnNames(soleResolvedSource(globResolution, glob).metadata().schema()));
        assertEquals(expected, columnNames(soleResolvedSource(commaResolution, comma).metadata().schema()));
    }

    public void testSingleFilePartitionShadowNarrowsMapping() throws Exception {
        String path = "s3://bucket/data/year=2024/file.parquet";
        List<DatasetField> schema = List.of(attr("year", DataType.KEYWORD), attr("name", DataType.KEYWORD));
        Map<String, List<DatasetField>> schemasByPath = Map.of(path, schema);

        ExternalSourceResolution resolution = resolveSingleFile(path, schemasByPath);
        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, path);
        assertNotNull(resolved);
        List<DatasetField> resolvedSchema = resolved.metadata().schema();
        assertEquals(2, resolvedSchema.size());
        assertEquals("name", resolvedSchema.get(0).name());
        assertEquals("year", resolvedSchema.get(1).name());
        assertEquals(DataType.INTEGER, resolvedSchema.get(1).dataType());

        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = resolved.schemaMap();
        assertEquals(1, schemaMap.size());
        SchemaReconciliation.FileSchemaInfo info = schemaMap.values().iterator().next();
        assertEquals("physical file schema still has year", schema, info.fileSchema().attributes());
        ColumnMapping mapping = info.mapping();
        assertEquals(1, mapping.width());
        assertFalse(mapping.isIdentity());
        // 'name' is at physical position 1; the shadowed physical 'year' (position 0) is not read.
        assertEquals(1, mapping.localIndex(0));
        assertNull(mapping.cast(0));

        List<String> warnings = resolution.warnings();
        assertEquals(2, warnings.size());
        assertEquals(
            "Columns named like a partition key are read from the path, not the file; set [partition_detection] to [none] to read the file",
            warnings.get(0)
        );
        assertEquals("column [year]: also a partition key", warnings.get(1));
    }

    public void testStrictSingleFileEnrichesDeclaredSchemaWithPartitions() throws Exception {
        String path = "s3://bucket/data/year=2024/month=01/file.parquet";
        List<DatasetField> schema = List.of(attr("value", DataType.DOUBLE));
        Map<String, List<DatasetField>> schemasByPath = Map.of(path, schema);
        DatasetMapping declared = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.FALSE, Map.of("value", new DatasetFieldMapping("double", null)))
        );

        ExternalSourceResolver resolver = createResolver(schemasByPath, Map.of());
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(path), Map.of(path, new HashMap<>()), null, Map.of(path, declared), null, future);
        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(future.actionGet(), path);
        assertNotNull(resolved);

        List<DatasetField> resolvedSchema = resolved.metadata().schema();
        assertEquals(3, resolvedSchema.size());
        assertEquals("value", resolvedSchema.get(0).name());
        assertEquals("year", resolvedSchema.get(1).name());
        assertEquals("month", resolvedSchema.get(2).name());

        SchemaReconciliation.FileSchemaInfo info = resolved.schemaMap().values().iterator().next();
        ColumnMapping mapping = info.mapping();
        assertTrue(mapping.isIdentity());
        assertEquals("identity over declared width", 1, mapping.width());
        assertEquals(List.of("value"), info.fileSchema().attributes().stream().map(DatasetField::name).toList());
    }

    public void testStrictSingleFileRejectsDeclaredPartitionCollision() throws Exception {
        String path = "s3://bucket/data/year=2024/file.parquet";
        List<DatasetField> schema = List.of(attr("value", DataType.DOUBLE));
        Map<String, List<DatasetField>> schemasByPath = Map.of(path, schema);
        DatasetMapping declared = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.FALSE, Map.of("year", new DatasetFieldMapping("integer", null)))
        );

        ExternalSourceResolver resolver = createResolver(schemasByPath, Map.of());
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(path), Map.of(path, new HashMap<>()), null, Map.of(path, declared), null, future);
        Exception e = expectThrows(Exception.class, future::actionGet);
        assertThat(e.getMessage(), containsString("collides with a partition column"));
    }

    public void testNonStrictOverlayRejectsDeclaredPartitionCollisionOnSingleFile() throws Exception {
        String path = "s3://bucket/data/year=2024/file.parquet";
        List<DatasetField> schema = List.of(attr("value", DataType.DOUBLE));
        Map<String, List<DatasetField>> schemasByPath = Map.of(path, schema);
        DatasetMapping overlay = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.TRUE, Map.of("year", new DatasetFieldMapping("integer", null)))
        );

        ExternalSourceResolver resolver = createResolver(schemasByPath, Map.of());
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(path), Map.of(path, new HashMap<>()), null, Map.of(path, overlay), null, future);
        Exception e = expectThrows(Exception.class, future::actionGet);
        assertThat(e.getMessage(), containsString("collides with a partition column"));
    }

    public void testSingleFileReservedPartitionRenameReachesResolutionWarnings() throws Exception {
        String path = "s3://bucket/data/_index=alpha/file.parquet";
        List<DatasetField> schema = List.of(attr("value", DataType.DOUBLE));
        Map<String, List<DatasetField>> schemasByPath = Map.of(path, schema);

        ExternalSourceResolution resolution = resolveSingleFile(path, schemasByPath);
        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, path);
        assertNotNull(resolved);
        assertThat(columnNames(resolved.metadata().schema()), hasItem("_partition._index"));
        assertThat(resolution.warnings(), hasItem("partition key [_index] is named [_partition._index]"));
    }

    // ===== ExternalSchema type preservation =====

    public void testSchemaTypesPreserved() throws Exception {
        List<DatasetField> schema = List.of(
            attr("id", DataType.LONG),
            attr("name", DataType.KEYWORD),
            attr("score", DataType.DOUBLE),
            attr("active", DataType.BOOLEAN),
            attr("count", DataType.INTEGER)
        );

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/typed.parquet", schema);

        ExternalSourceResolution resolution = resolveMultiFile(
            "s3://bucket/data/*.parquet",
            schemasByPath,
            List.of(entry("s3://bucket/data/typed.parquet", 100))
        );

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/*.parquet");
        List<DatasetField> resolvedSchema = resolved.metadata().schema();
        assertEquals(5, resolvedSchema.size());
        assertEquals(DataType.LONG, resolvedSchema.get(0).dataType());
        assertEquals(DataType.KEYWORD, resolvedSchema.get(1).dataType());
        assertEquals(DataType.DOUBLE, resolvedSchema.get(2).dataType());
        assertEquals(DataType.BOOLEAN, resolvedSchema.get(3).dataType());
        assertEquals(DataType.INTEGER, resolvedSchema.get(4).dataType());
    }

    // ===== Default schema resolution strategy =====

    /**
     * Query omit-key fallback ({@code effectiveSchemaResolution(null/missing)})
     * must equal {@link FormatReader#DEFAULT_SCHEMA_RESOLUTION}.
     */
    public void testDefaultSchemaResolutionIsSingleSourceOfTruth() {
        assertEquals(FormatReader.SchemaResolution.FIRST_FILE_WINS, FormatReader.DEFAULT_SCHEMA_RESOLUTION);
        assertEquals(
            "Resolver's null-config fallback must equal the FormatReader.DEFAULT_SCHEMA_RESOLUTION constant",
            FormatReader.DEFAULT_SCHEMA_RESOLUTION,
            ExternalSourceResolver.effectiveSchemaResolution(null)
        );
        assertEquals(
            "Resolver's missing-key fallback must equal the FormatReader.DEFAULT_SCHEMA_RESOLUTION constant",
            FormatReader.DEFAULT_SCHEMA_RESOLUTION,
            ExternalSourceResolver.effectiveSchemaResolution(Map.of())
        );
    }

    // ===== Multiple paths resolution =====

    public void testMultiplePathsResolvedIndependently() throws Exception {
        List<DatasetField> schema1 = List.of(attr("a", DataType.INTEGER));
        List<DatasetField> schema2 = List.of(attr("b", DataType.KEYWORD));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/dir1/f1.parquet", schema1);
        schemasByPath.put("s3://bucket/dir2/f2.parquet", schema2);

        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
        listingsByPrefix.put("s3://bucket/dir1/", List.of(entry("s3://bucket/dir1/f1.parquet", 100)));
        listingsByPrefix.put("s3://bucket/dir2/", List.of(entry("s3://bucket/dir2/f2.parquet", 200)));

        ExternalSourceResolution resolution = resolveMultiplePaths(
            List.of("s3://bucket/dir1/*.parquet", "s3://bucket/dir2/*.parquet"),
            schemasByPath,
            listingsByPrefix
        );

        ExternalSourceResolution.ResolvedSource resolved1 = soleResolvedSource(resolution, "s3://bucket/dir1/*.parquet");
        assertNotNull(resolved1);
        assertEquals("a", resolved1.metadata().schema().get(0).name());

        ExternalSourceResolution.ResolvedSource resolved2 = soleResolvedSource(resolution, "s3://bucket/dir2/*.parquet");
        assertNotNull(resolved2);
        assertEquals("b", resolved2.metadata().schema().get(0).name());
    }

    // ===== Config passthrough =====

    public void testConfigPassedThroughToMetadata() throws Exception {
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/f.parquet", schema);

        Map<String, Object> config = Map.of("access_key", "test-key", "secret_key", "test-secret");

        ExternalSourceResolution resolution = resolveMultiFileWithConfig(
            "s3://bucket/data/*.parquet",
            schemasByPath,
            List.of(entry("s3://bucket/data/f.parquet", 100)),
            config
        );

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/*.parquet");
        assertNotNull(resolved);
        assertEquals("test-key", resolved.metadata().config().get("access_key"));
        assertEquals("test-secret", resolved.metadata().config().get("secret_key"));
    }

    // ===== Partition column enrichment =====

    public void testPartitionColumnsAppendedAtTail() throws Exception {
        List<DatasetField> schema = List.of(attr("emp_no", DataType.INTEGER), attr("name", DataType.KEYWORD));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/year=2024/file1.parquet", schema);
        schemasByPath.put("s3://bucket/data/year=2023/file2.parquet", schema);

        ExternalSourceResolution resolution = resolveMultiFile(
            "s3://bucket/data/year=*/*.parquet",
            schemasByPath,
            List.of(entry("s3://bucket/data/year=2024/file1.parquet", 100), entry("s3://bucket/data/year=2023/file2.parquet", 200))
        );

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/year=*/*.parquet");
        assertNotNull(resolved);
        List<DatasetField> resolvedSchema = resolved.metadata().schema();
        assertEquals(3, resolvedSchema.size());
        assertEquals("emp_no", resolvedSchema.get(0).name());
        assertEquals("name", resolvedSchema.get(1).name());
        assertEquals("year", resolvedSchema.get(2).name());
        assertEquals(DataType.INTEGER, resolvedSchema.get(2).dataType());
    }

    public void testPartitionColumnConflictPartitionWins() throws Exception {
        List<DatasetField> schema = List.of(attr("year", DataType.KEYWORD), attr("name", DataType.KEYWORD));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/year=2024/file1.parquet", schema);
        schemasByPath.put("s3://bucket/data/year=2023/file2.parquet", schema);

        ExternalSourceResolution resolution = resolveMultiFile(
            "s3://bucket/data/year=*/*.parquet",
            schemasByPath,
            List.of(entry("s3://bucket/data/year=2024/file1.parquet", 100), entry("s3://bucket/data/year=2023/file2.parquet", 200))
        );

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/year=*/*.parquet");
        assertNotNull(resolved);
        List<DatasetField> resolvedSchema = resolved.metadata().schema();
        assertEquals(2, resolvedSchema.size());
        assertEquals("name", resolvedSchema.get(0).name());
        assertEquals("year", resolvedSchema.get(1).name());
        // Partition column type should be INTEGER (from path), not KEYWORD (from data)
        assertEquals(DataType.INTEGER, resolvedSchema.get(1).dataType());

        // Shadowing the physical 'year' column emits a one-time client warning (summary + one detail).
        List<String> warnings = resolution.warnings();
        assertEquals(2, warnings.size());
        assertEquals(
            "Columns named like a partition key are read from the path, not the file; set [partition_detection] to [none] to read the file",
            warnings.get(0)
        );
        assertEquals("column [year]: also a partition key", warnings.get(1));
    }

    /**
     * Per-file {@code schemaMap} contract under a partition/physical-column collision, across every
     * schema resolution strategy. The data files carry a physical {@code year} column that collides
     * with the {@code year=...} partition key; shadowing must drop the physical column from the
     * unified schema and from each per-file mapping's <em>output</em>, while preserving the file's
     * physical schema so a positional reader (e.g. CSV) still parses every column.
     * <p>
     * Locks the reconciliation-path fix ({@code shadowPartitionCollisions}) for {@code UNION_BY_NAME}
     * and {@code STRICT} alongside the {@code FIRST_FILE_WINS} fast path: the coordinator schema is
     * data-only with the partition column appended, and every per-file mapping is data-only width and
     * non-identity. A regression in the recomputed mapping width or a dropped/added cast would fail
     * here even though {@link #testPartitionColumnConflictPartitionWins} (omitted key = first_file_wins)
     * only checks the coordinator schema and the warning.
     */
    public void testCollisionSchemaMapDropsPhysicalColumnPerStrategy() throws Exception {
        // Identical schemas across files so STRICT can run; 'year' (KEYWORD) collides with the partition key.
        List<DatasetField> schema = List.of(attr("year", DataType.KEYWORD), attr("name", DataType.KEYWORD));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/year=2024/file1.parquet", schema);
        schemasByPath.put("s3://bucket/data/year=2023/file2.parquet", schema);

        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/year=2024/file1.parquet", 100),
            entry("s3://bucket/data/year=2023/file2.parquet", 200)
        );

        for (FormatReader.SchemaResolution strategy : List.of(
            FormatReader.SchemaResolution.FIRST_FILE_WINS,
            FormatReader.SchemaResolution.UNION_BY_NAME,
            FormatReader.SchemaResolution.STRICT
        )) {
            ExternalSourceResolution resolution = resolveMultiFileWithConfig(
                "s3://bucket/data/year=*/*.parquet",
                schemasByPath,
                listing,
                configFor(strategy)
            );

            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/year=*/*.parquet");
            assertNotNull("[" + strategy + "] resolved source must not be null", resolved);

            // Coordinator schema: physical 'year' shadowed, partition 'year' (INTEGER from path) appended after data.
            // _file.* columns are request-driven now, so the resolved schema is just [name, year].
            List<DatasetField> resolvedSchema = resolved.metadata().schema();
            assertEquals("[" + strategy + "] schema width", 2, resolvedSchema.size());
            assertEquals("[" + strategy + "] data column kept", "name", resolvedSchema.get(0).name());
            assertEquals("[" + strategy + "] partition column appended", "year", resolvedSchema.get(1).name());
            assertEquals("[" + strategy + "] partition type from path", DataType.INTEGER, resolvedSchema.get(1).dataType());

            // Per-file schemaMap: the physical schema is preserved (positional readers parse every column);
            // the mapping is data-only width 1 ('name' only) and non-identity (drops the physical 'year').
            Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap = resolved.schemaMap();
            assertEquals("[" + strategy + "] one schemaMap entry per file", 2, schemaMap.size());
            for (Map.Entry<StoragePath, SchemaReconciliation.FileSchemaInfo> e : schemaMap.entrySet()) {
                assertEquals(
                    "[" + strategy + "] " + e.getKey() + ": file schema keeps the physical 'year' column",
                    schema,
                    e.getValue().fileSchema().attributes()
                );
                ColumnMapping mapping = e.getValue().mapping();
                assertNotNull("[" + strategy + "] " + e.getKey() + ": mapping must be set", mapping);
                assertEquals("[" + strategy + "] " + e.getKey() + ": mapping width is data-only", 1, mapping.width());
                assertFalse("[" + strategy + "] " + e.getKey() + ": mapping is non-identity", mapping.isIdentity());
                // 'name' is at physical position 1; the shadowed physical 'year' (position 0) is not read.
                assertEquals("[" + strategy + "] " + e.getKey() + ": 'name' maps to physical position 1", 1, mapping.localIndex(0));
                assertNull("[" + strategy + "] " + e.getKey() + ": no cast on the kept column", mapping.cast(0));
            }

            // Every strategy emits the one-time shadow warning on the resolution object.
            List<String> warnings = resolution.warnings();
            assertEquals("[" + strategy + "] summary + one detail", 2, warnings.size());
            assertThat(
                "[" + strategy + "] detail names the shadowed column",
                warnings.get(1),
                containsString("column [year]: also a partition key")
            );
        }
    }

    public void testNoPartitionsSchemaUnchanged() throws Exception {
        List<DatasetField> schema = List.of(attr("a", DataType.INTEGER), attr("b", DataType.KEYWORD));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/file1.parquet", schema);
        schemasByPath.put("s3://bucket/data/file2.parquet", schema);

        ExternalSourceResolution resolution = resolveMultiFile(
            "s3://bucket/data/*.parquet",
            schemasByPath,
            List.of(entry("s3://bucket/data/file1.parquet", 100), entry("s3://bucket/data/file2.parquet", 200))
        );

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/*.parquet");
        assertNotNull(resolved);
        List<DatasetField> resolvedSchema = resolved.metadata().schema();
        assertEquals(2, resolvedSchema.size());
        assertEquals("a", resolvedSchema.get(0).name());
        assertEquals("b", resolvedSchema.get(1).name());
    }

    public void testMultiplePartitionColumns() throws Exception {
        List<DatasetField> schema = List.of(attr("value", DataType.DOUBLE));

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/year=2024/month=01/file.parquet", schema);
        schemasByPath.put("s3://bucket/data/year=2023/month=12/file.parquet", schema);

        ExternalSourceResolution resolution = resolveMultiFile(
            "s3://bucket/data/year=*/month=*/*.parquet",
            schemasByPath,
            List.of(
                entry("s3://bucket/data/year=2024/month=01/file.parquet", 100),
                entry("s3://bucket/data/year=2023/month=12/file.parquet", 200)
            )
        );

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/data/year=*/month=*/*.parquet");
        assertNotNull(resolved);
        List<DatasetField> resolvedSchema = resolved.metadata().schema();
        assertEquals(3, resolvedSchema.size());
        // Data column is first
        assertEquals("value", resolvedSchema.get(0).name());
        // Partition columns appended at tail in path declaration order
        assertEquals("year", resolvedSchema.get(1).name());
        assertEquals("month", resolvedSchema.get(2).name());
        assertEquals(DataType.INTEGER, resolvedSchema.get(1).dataType());
        assertEquals(DataType.INTEGER, resolvedSchema.get(2).dataType());
        // End-to-end check: HivePartitionDetector produced non-null values for every file, so the
        // resolver marks both partition columns non-nullable.
        assertFalse(resolvedSchema.get(1).nullable());
        assertFalse(resolvedSchema.get(2).nullable());
    }

    public void testEnrichSchemaWithPartitionColumnsDirectly() {
        List<DatasetField> originalSchema = List.of(attr("a", DataType.INTEGER), attr("b", DataType.KEYWORD));
        ExternalSourceMetadata metadata = createStubMetadata("s3://bucket/file.parquet", originalSchema);

        LinkedHashMap<String, DataType> partCols = new LinkedHashMap<>();
        partCols.put("year", DataType.INTEGER);
        partCols.put("region", DataType.KEYWORD);
        PartitionMetadata partitions = new PartitionMetadata(partCols, Map.of());

        ExternalSourceMetadata enriched = ExternalSourceResolver.enrichSchemaWithPartitionColumns(metadata, partitions);
        List<DatasetField> schema = enriched.schema();
        assertEquals(4, schema.size());
        assertEquals("a", schema.get(0).name());
        assertEquals("b", schema.get(1).name());
        // Partition columns appended at tail in declaration order
        assertEquals("year", schema.get(2).name());
        assertEquals("region", schema.get(3).name());
        assertEquals(DataType.INTEGER, schema.get(2).dataType());
        assertEquals(DataType.KEYWORD, schema.get(3).dataType());
        // No per-file evidence is supplied here: every partition column must stay nullable.
        assertTrue(schema.get(2).nullable());
        assertTrue(schema.get(3).nullable());
    }

    public void testEnrichSchemaWithPartitionColumnsEmitsNullabilityFalseWhenNoNulls() {
        // Per-query optimization: when every matched file has a non-null value for the partition
        // column, the resolver marks it non-nullable so downstream rules that consult nullability
        // (Coalesce simplification, PropagateNullable) have correct metadata.
        List<DatasetField> originalSchema = List.of(attr("value", DataType.DOUBLE));
        ExternalSourceMetadata metadata = createStubMetadata("s3://bucket/data/*.parquet", originalSchema);

        LinkedHashMap<String, DataType> partCols = new LinkedHashMap<>();
        partCols.put("year", DataType.INTEGER);
        partCols.put("month", DataType.INTEGER);

        Map<StoragePath, Map<String, Object>> filePartitions = new LinkedHashMap<>();
        filePartitions.put(StoragePath.of("s3://bucket/data/year=2024/month=01/f1.parquet"), Map.of("year", 2024, "month", 1));
        filePartitions.put(StoragePath.of("s3://bucket/data/year=2024/month=02/f2.parquet"), Map.of("year", 2024, "month", 2));
        PartitionMetadata partitions = new PartitionMetadata(partCols, filePartitions);

        ExternalSourceMetadata enriched = ExternalSourceResolver.enrichSchemaWithPartitionColumns(metadata, partitions);
        List<DatasetField> schema = enriched.schema();
        assertEquals(3, schema.size());
        assertEquals("year", schema.get(1).name());
        assertEquals("month", schema.get(2).name());
        assertFalse(schema.get(1).nullable());
        assertFalse(schema.get(2).nullable());
    }

    public void testEnrichSchemaWithPartitionColumnsEmitsNullabilityTrueForHiveDefaultSentinel() {
        // When at least one file lives under __HIVE_DEFAULT_PARTITION__ (decoded to null in
        // PartitionMetadata value rows by HivePartitionDetector), the resolver must keep
        // that column nullable. Sibling partition columns that are still all-non-null
        // remain non-nullable.
        List<DatasetField> originalSchema = List.of(attr("value", DataType.DOUBLE));
        ExternalSourceMetadata metadata = createStubMetadata("s3://bucket/data/*.parquet", originalSchema);

        LinkedHashMap<String, DataType> partCols = new LinkedHashMap<>();
        partCols.put("year", DataType.INTEGER);
        partCols.put("month", DataType.INTEGER);

        Map<StoragePath, Map<String, Object>> filePartitions = new LinkedHashMap<>();
        filePartitions.put(StoragePath.of("s3://bucket/data/year=2024/month=01/f1.parquet"), Map.of("year", 2024, "month", 1));
        Map<String, Object> nullMonth = new HashMap<>();
        nullMonth.put("year", 2024);
        nullMonth.put("month", null);
        filePartitions.put(StoragePath.of("s3://bucket/data/year=2024/month=__HIVE_DEFAULT_PARTITION__/f2.parquet"), nullMonth);
        PartitionMetadata partitions = new PartitionMetadata(partCols, filePartitions);

        ExternalSourceMetadata enriched = ExternalSourceResolver.enrichSchemaWithPartitionColumns(metadata, partitions);
        List<DatasetField> schema = enriched.schema();
        assertEquals(3, schema.size());
        assertEquals("year", schema.get(1).name());
        assertEquals("month", schema.get(2).name());
        // year has no nulls in the matched fileset → provably non-null.
        assertFalse(schema.get(1).nullable());
        // month contains a sentinel-decoded null → must stay nullable.
        assertTrue(schema.get(2).nullable());
    }

    public void testEnrichSchemaWithPartitionColumnsShadowsCollidingPhysicalColumn() {
        // Collision: a physical column 'year' coexists with a same-named Hive partition key. The
        // resolver drops the physical column and appends the partition column at the
        // tail (Spark/DuckDB shadowing: path-derived value wins), keeping the schema width stable.
        List<DatasetField> originalSchema = List.of(
            attr("id", DataType.INTEGER),
            attr("year", DataType.INTEGER),
            attr("value", DataType.KEYWORD)
        );
        ExternalSourceMetadata metadata = createStubMetadata("s3://bucket/data/*.parquet", originalSchema);

        LinkedHashMap<String, DataType> partCols = new LinkedHashMap<>();
        partCols.put("year", DataType.INTEGER);
        PartitionMetadata partitions = new PartitionMetadata(partCols, Map.of());

        ExternalSourceMetadata enriched = ExternalSourceResolver.enrichSchemaWithPartitionColumns(metadata, partitions);
        List<DatasetField> schema = enriched.schema();

        // Physical 'year' dropped, partition 'year' appended after the surviving data columns.
        assertEquals(3, schema.size());
        assertEquals("id", schema.get(0).name());
        assertEquals("value", schema.get(1).name());
        assertEquals("year", schema.get(2).name());
        // The partition column is non-nullable only on per-file evidence, which this call does not supply.
        assertTrue(schema.get(2).nullable());

        // A one-time summary plus one detail per shadowed column is recorded on the response headers.
        List<String> warnings = drainWarnings();
        assertEquals(2, warnings.size());
        assertEquals(
            "Columns named like a partition key are read from the path, not the file; set [partition_detection] to [none] to read the file",
            warnings.get(0)
        );
        assertEquals("column [year]: also a partition key", warnings.get(1));
    }

    public void testEnrichSchemaWithPartitionColumnsNoCollisionEmitsNoWarning() {
        // No name overlap between data columns and partition keys: no shadow warning is emitted.
        List<DatasetField> originalSchema = List.of(attr("id", DataType.INTEGER), attr("value", DataType.KEYWORD));
        ExternalSourceMetadata metadata = createStubMetadata("s3://bucket/data/*.parquet", originalSchema);

        LinkedHashMap<String, DataType> partCols = new LinkedHashMap<>();
        partCols.put("year", DataType.INTEGER);
        PartitionMetadata partitions = new PartitionMetadata(partCols, Map.of());

        ExternalSourceResolver.enrichSchemaWithPartitionColumns(metadata, partitions);

        assertNull("no collision means no Warning header", threadContext.getResponseHeaders().get("Warning"));
    }

    private List<String> drainWarnings() {
        List<String> raw = threadContext.getResponseHeaders().getOrDefault("Warning", List.of());
        List<String> messages = raw.stream().map(s -> HeaderWarning.extractWarningValueFromWarningHeader(s, false)).toList();
        // stashContext installs a fresh empty context, clearing the recorded Warning headers so the
        // ESTestCase.ensureNoWarnings() teardown does not flag them and subsequent resolves start clean.
        threadContext.stashContext();
        return messages;
    }

    private ExternalSourceMetadata createStubMetadata(String location, List<DatasetField> schema) {
        return new ExternalSourceMetadata() {
            @Override
            public String location() {
                return location;
            }

            @Override
            public List<DatasetField> schema() {
                return schema;
            }

            @Override
            public String sourceType() {
                return "parquet";
            }
        };
    }

    // ===== Config validation =====

    /**
     * Unknown configuration keys must be rejected by the resolver before any factory consumer
     * (resolveMetadata or operatorFactory) is invoked.
     */
    public void testResolverRejectsUnknownConfigKeyOnSingleFilePath() throws Exception {
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));
        Map<String, List<DatasetField>> schemasByPath = Map.of("s3://bucket/data/file.parquet", schema);

        ExternalSourceResolver resolver = createStrictValidationResolver(schemasByPath, Map.of(), new AtomicInteger());
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(
            resolver,
            List.of("s3://bucket/data/file.parquet"),
            Map.of("s3://bucket/data/file.parquet", Map.of("bogus_unknown_key", "value")),
            future
        );

        Exception e = expectThrows(Exception.class, future::actionGet);
        assertThat(e.getMessage(), containsString("bogus_unknown_key"));
    }

    /**
     * Unknown config keys are rejected before resolveMetadata is invoked on the cache-miss path.
     * Confirmed by asserting zero schema reads on validation failure: if validation fired only
     * inside resolveMetadata, the format reader would be reached first.
     */
    public void testResolverRejectsUnknownConfigKeyBeforeAnyFactoryRead() throws Exception {
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));
        Map<String, List<DatasetField>> schemasByPath = Map.of("s3://bucket/data/file.parquet", schema);

        AtomicInteger readerCallCount = new AtomicInteger();
        ExternalSourceResolver resolver = createStrictValidationResolver(schemasByPath, Map.of(), readerCallCount);
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(
            resolver,
            List.of("s3://bucket/data/file.parquet"),
            Map.of("s3://bucket/data/file.parquet", Map.of("bogus_unknown_key", "value")),
            future
        );

        Exception e = expectThrows(Exception.class, future::actionGet);
        assertThat(e.getMessage(), containsString("bogus_unknown_key"));
        assertEquals("validateConfig must fire before resolveMetadata; the format reader must not be reached", 0, readerCallCount.get());
    }

    // ===== Back-pressure / unavailability during resolution =====

    /**
     * The format spec of an external source exercised by the back-pressure tests: {@code parquet} is a footer
     * format (in {@link ExternalSourceResolver#FILE_TYPED_FORMATS}, so it takes the file-typed cache-key branch),
     * while {@code csv} and {@code ndjson} are text formats that take the other branch. The permit-exhaustion fix
     * lives below the format reader, so all three must behave identically; parametrizing across them guards against
     * a future format-specific short-circuit in the resolver reintroducing the masking.
     */
    private static final List<String[]> BACK_PRESSURE_FORMATS = List.of(
        new String[] { "parquet", ".parquet" },
        new String[] { "csv", ".csv" },
        new String[] { "ndjson", ".ndjson" }
    );

    /**
     * A terminal permit-exhaustion / unavailability failure during metadata resolution reaches the resolver as an
     * {@link ExternalUnavailableException} (503). The factory loop preserves that status carrier, and the resolver
     * must still recover a 503 buried by the schema cache's {@code ExecutionException} so a transient capacity
     * condition is not masked as a 400. Verified for every format because the recovery is format-independent.
     */
    public void testMetadataResolutionUnavailabilitySurfacesAs503() {
        for (String[] format : BACK_PRESSURE_FORMATS) {
            String formatName = format[0];
            String path = "s3://bucket/data/file" + format[1];
            Map<String, List<DatasetField>> schemasByPath = Map.of(path, List.of(attr("x", DataType.INTEGER)));
            ExternalSourceResolver resolver = createResolverWithFailingMetadata(
                formatName,
                format[1],
                schemasByPath,
                () -> new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L),
                null
            );
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(path), Map.of(), future);

            ExternalUnavailableException e = expectThrows(ExternalUnavailableException.class, future::actionGet);
            assertEquals("format [" + formatName + "] must surface 503", RestStatus.SERVICE_UNAVAILABLE, e.status());
        }
    }

    /**
     * The schema cache resolves a miss by running the metadata read inside its loader and re-throwing any failure
     * wrapped in an {@link java.util.concurrent.ExecutionException}. So on the cacheable path the 503 arrives buried
     * one layer deeper (ExecutionException over the factory's IllegalArgumentException over the
     * {@link ExternalUnavailableException}); the resolver must still recover it and surface a 503, not a 400 or 500.
     * Parametrized across formats because footer ({@code parquet}) and text ({@code csv}/{@code ndjson}) formats take
     * different file-typed cache-key branches on the way to the failing read.
     */
    public void testMetadataResolutionUnavailabilitySurfacesAs503ThroughSchemaCache() {
        for (String[] format : BACK_PRESSURE_FORMATS) {
            String formatName = format[0];
            String path = "s3://bucket/data/file" + format[1];
            Map<String, List<DatasetField>> schemasByPath = Map.of(path, List.of(attr("x", DataType.INTEGER)));
            try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
                ExternalSourceResolver resolver = createResolverWithFailingMetadata(
                    formatName,
                    format[1],
                    schemasByPath,
                    () -> new ExternalUnavailableException(Condition.STORE_UNAVAILABLE, StoragePath.NONE, "", "", false, 0L),
                    cacheService
                );
                PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
                resolvePaths(resolver, List.of(path), Map.of(), future);

                ExternalUnavailableException e = expectThrows(ExternalUnavailableException.class, future::actionGet);
                assertEquals("format [" + formatName + "] must surface 503", RestStatus.SERVICE_UNAVAILABLE, e.status());
            }
        }
    }

    /**
     * An interrupt during permit acquisition reaches the resolver as an {@link EsRejectedExecutionException} (429).
     * Like the 503 case, a cache wrapper can bury it, so the resolver must recover the 429 from the cause chain
     * and surface a node-level rejection as 429 rather than a masked 400. Verified for every format because the
     * recovery is format-independent.
     */
    public void testMetadataResolutionInterruptSurfacesAs429() {
        for (String[] format : BACK_PRESSURE_FORMATS) {
            String formatName = format[0];
            String path = "s3://bucket/data/file" + format[1];
            Map<String, List<DatasetField>> schemasByPath = Map.of(path, List.of(attr("x", DataType.INTEGER)));
            ExternalSourceResolver resolver = createResolverWithFailingMetadata(
                formatName,
                format[1],
                schemasByPath,
                () -> new EsRejectedExecutionException("Interrupted while acquiring cloud API concurrency permit"),
                null
            );
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(path), Map.of(), future);

            EsRejectedExecutionException e = expectThrows(EsRejectedExecutionException.class, future::actionGet);
            assertEquals("format [" + formatName + "] must surface 429", RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(e));
        }
    }

    /**
     * The cacheable path buries the {@link EsRejectedExecutionException} one layer deeper (the schema cache re-throws the
     * loader failure wrapped in an {@link java.util.concurrent.ExecutionException} over the factory's
     * {@link IllegalArgumentException}); the resolver must still recover it and surface a 429, not a 400 or 500.
     */
    public void testMetadataResolutionInterruptSurfacesAs429ThroughSchemaCache() {
        for (String[] format : BACK_PRESSURE_FORMATS) {
            String formatName = format[0];
            String path = "s3://bucket/data/file" + format[1];
            Map<String, List<DatasetField>> schemasByPath = Map.of(path, List.of(attr("x", DataType.INTEGER)));
            try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
                ExternalSourceResolver resolver = createResolverWithFailingMetadata(
                    formatName,
                    format[1],
                    schemasByPath,
                    () -> new EsRejectedExecutionException("Interrupted while acquiring cloud API concurrency permit"),
                    cacheService
                );
                PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
                resolvePaths(resolver, List.of(path), Map.of(), future);

                EsRejectedExecutionException e = expectThrows(EsRejectedExecutionException.class, future::actionGet);
                assertEquals("format [" + formatName + "] must surface 429", RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(e));
            }
        }
    }

    /**
     * The everyday failure — the object is missing, unreadable, or not the format it claims to be — reaches the
     * resolver as a checked {@link IOException} from the reader. Whatever wrapping it picks up on the way out, the
     * message the caller sees must carry the reader's own diagnosis and must not contain a JVM type name.
     * <p>
     * Asserted on the uncached path. On the cacheable rail the failure is additionally wrapped by
     * {@code Cache#computeIfAbsent} in an {@code ExecutionException} whose message is its cause's {@code toString()},
     * which prefixes a JVM type name onto whatever is inside; removing that wrapper is the subject of a separate
     * change, and this one is about making the message inside it worth reading. The two compose — with the wrapper
     * gone, what the client sees is exactly what is asserted here.
     * <p>
     * Status is deliberately not asserted: this change is scoped to messages. Status of the same I/O
     * path is pinned by {@link #testAnIoFailureFromAFactoryStaysAClientError}.
     */
    public void testMetadataResolutionUnreadableObjectCarriesTheReaderDetail() {
        String detail = "Object not found: the reader's own words";
        for (String[] format : BACK_PRESSURE_FORMATS) {
            String formatName = format[0];
            String path = "s3://bucket/data/file" + format[1];
            Map<String, List<DatasetField>> schemasByPath = Map.of(path, List.of(attr("x", DataType.INTEGER)));
            ExternalSourceResolver resolver = createResolverWithFailingMetadata(
                formatName,
                format[1],
                schemasByPath,
                () -> new IOException(detail),
                null
            );
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(path), Map.of(), future);

            String where = "format [" + formatName + "]";
            Exception e = expectThrows(Exception.class, future::actionGet);
            String msg = e.getMessage();
            assertThat(where + " must carry the reader's diagnosis", msg, containsString(detail));
            assertThat(where + " must not expose the storage path", msg, not(containsString(path)));
            assertThat(where + " must not leak a java type name", msg, not(containsString("java.")));
        }
    }

    /**
     * An unchecked invariant break from a format reader must stay a 500. {@code FileSourceFactory} only
     * catches {@link IOException}, so the {@link IllegalStateException} is the factory's last failure —
     * and must not be retyped as a client error by {@code lastFactoryFailure}.
     */
    public void testAnInvariantBreakFromAFactoryStaysAServerError() {
        String path = "s3://bucket/data/file.parquet";
        String detail = "column count is negative";
        ExternalSourceResolver resolver = createResolverWithFailingMetadata(
            "parquet",
            ".parquet",
            Map.of(path, List.of(attr("x", DataType.INTEGER))),
            () -> new IllegalStateException(detail),
            null
        );
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(path), Map.of(), future);

        Exception e = expectThrows(Exception.class, future::actionGet);
        assertEquals(RestStatus.INTERNAL_SERVER_ERROR, ExceptionsHelper.status(e));
        assertThat(e.getMessage(), containsString(detail));
    }

    /**
     * A checked I/O failure from a factory must stay a 400 so the factory-status change is not a
     * blanket promotion of every resolve failure to 500.
     */
    public void testAnIoFailureFromAFactoryStaysAClientError() {
        String path = "s3://bucket/data/file.parquet";
        String detail = "Could not read footer";
        ExternalSourceResolver resolver = createResolverWithFailingMetadata(
            "parquet",
            ".parquet",
            Map.of(path, List.of(attr("x", DataType.INTEGER))),
            () -> new IOException(detail),
            null
        );
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(path), Map.of(), future);

        Exception e = expectThrows(Exception.class, future::actionGet);
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
        assertThat(e.getMessage(), containsString(detail));
    }

    /**
     * The asynchronous factory rail ({@code resolveWithFactory}, used for glob fan-out) must classify
     * an invariant break the same way as the synchronous {@code resolveSingleSource} rail.
     */
    public void testAnInvariantBreakFromAnAsyncFactoryStaysAServerError() {
        String glob = "s3://bucket/data/*.parquet";
        String file = "s3://bucket/data/file.parquet";
        String detail = "column count is negative";
        Map<String, List<DatasetField>> schemas = Map.of(file, List.of(attr("x", DataType.INTEGER)));
        Map<String, List<StorageEntry>> listings = Map.of(StoragePath.of(glob).patternPrefix().toString(), List.of(entry(file, 100)));
        ExternalSourceResolver resolver = createResolverWithFailingMetadata(
            "parquet",
            ".parquet",
            schemas,
            listings,
            () -> new IllegalStateException(detail),
            null
        );
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(glob), Map.of(), future);

        Exception e = expectThrows(Exception.class, future::actionGet);
        assertEquals(RestStatus.INTERNAL_SERVER_ERROR, ExceptionsHelper.status(e));
        assertThat(e.getMessage(), containsString(detail));
    }

    /**
     * Cancellation from a factory must still win over the factory-failure classification: a cancelled
     * resolve is the query's outcome, not a 400 or a 500.
     */
    public void testACancelledResolveStillReportsCancellation() {
        String path = "s3://bucket/data/file.parquet";
        ExternalSourceResolver resolver = createResolverWithFailingMetadata(
            "parquet",
            ".parquet",
            Map.of(path, List.of(attr("x", DataType.INTEGER))),
            () -> new TaskCancelledException("cancelled"),
            null
        );
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(path), Map.of(), future);

        expectThrows(TaskCancelledException.class, future::actionGet);
    }

    /**
     * The storage path (bucket, prefix, full URI) must never appear in the error message — the reader's
     * diagnosis is the only user-visible content. Pins that neither the factory wrapper nor the resolver's
     * fall-through wrapper leaks the path.
     */
    public void testResolutionFailureDoesNotExposeStoragePath() {
        String path = "s3://bucket/data/file.csv";
        String detail = "CSV file has no schema line";
        Map<String, List<DatasetField>> schemasByPath = Map.of(path, List.of(attr("x", DataType.INTEGER)));
        ExternalSourceResolver resolver = createResolverWithFailingMetadata(
            "csv",
            ".csv",
            schemasByPath,
            () -> new IOException(detail),
            null
        );
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(path), Map.of(), future);

        Exception e = expectThrows(Exception.class, future::actionGet);
        String msg = e.getMessage();
        assertThat("the storage path must not appear in the error message", msg, not(containsString(path)));
        assertThat("the reader's diagnosis must be preserved", msg, containsString(detail));
    }

    /**
     * Two different unreadable-object conditions must not produce the same sentence: collapsing them onto one message
     * is what makes an external-source failure unactionable, since the reason is the only part of the response most
     * clients surface. Runs on the cached path, which is where the collapse happened.
     */
    public void testDistinctResolutionFailuresProduceDistinctMessages() {
        String path = "s3://bucket/data/file.csv";
        Map<String, List<DatasetField>> schemasByPath = Map.of(path, List.of(attr("x", DataType.INTEGER)));
        List<String> messages = new ArrayList<>();
        for (String detail : List.of("CSV file has no schema line", "Object not found: " + path)) {
            try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
                ExternalSourceResolver resolver = createResolverWithFailingMetadata(
                    "csv",
                    ".csv",
                    schemasByPath,
                    () -> new IOException(detail),
                    cacheService
                );
                PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
                resolvePaths(resolver, List.of(path), Map.of(), future);
                messages.add(expectThrows(Exception.class, future::actionGet).getMessage());
            }
            // Runs on the cacheable rail deliberately: distinctness has to survive the ExecutionException wrapper,
            // because that is the rail a real single-file resolve takes.
        }
        assertThat("distinct conditions must not share a message", messages.get(0), not(equalTo(messages.get(1))));
    }

    private static int occurrences(String haystack, String needle) {
        int count = 0;
        for (int i = haystack.indexOf(needle); i >= 0; i = haystack.indexOf(needle, i + needle.length())) {
            count++;
        }
        return count;
    }

    /**
     * The serve composes TWO stores: the file's own facts from the schema record, and the measurements from the
     * statistics store layered over them.
     * <p>
     * Tested directly on the composition, because that is the half a unit test can decide. Both warm-path
     * regressions in this change were serve-side, and both were caught end to end rather than here — the
     * resolver's other cases cover the predicate that picks an address and the miss counters, but nothing
     * asserted what the composition produces.
     * <p>
     * The call sites are covered by {@code ExternalCsvAggregatePushdownIT}, which is verified to go red when a
     * serve path stops asking for measurements: it was 8 of 21 red when the single-file rails were unwired. So
     * this pins the function and that pins the wiring; neither alone is enough, and saying so is the point.
     */
    public void testTheServeComposesFileFactsWithTheReadsMeasurements() {
        List<DatasetField> schema = List.of(attr("id", DataType.LONG));
        SchemaCacheEntry record = SchemaCacheEntry.from(
            schema,
            "csv",
            "s3://bucket/data/a.csv",
            Map.of(ExternalStats.MTIME_MILLIS_KEY, 1000L, ExternalStats.CONFIG_FINGERPRINT_KEY, "fp"),
            Map.of()
        );

        // With no measurements the file's own facts are served unchanged, and by IDENTITY - which is what
        // keeps sharesCachedSourceMetadata() meaningful for the wire-accounting path.
        ExternalSourceMetadata bare = ExternalSourceResolver.buildMetadataFromCache(record, schema, Map.of(), null, null);
        assertEquals("fp", bare.sourceMetadata().get(ExternalStats.CONFIG_FINGERPRINT_KEY));
        assertNull("nothing measured, nothing served", bare.sourceMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));

        // With measurements they are layered OVER the file facts, and the file facts survive.
        Map<String, Object> measured = Map.of(
            SourceStatisticsSerializer.STATS_ROW_COUNT,
            4321L,
            ExternalStats.READ_CONFIG_FINGERPRINT_KEY,
            "read-a"
        );
        ExternalSourceMetadata composed = ExternalSourceResolver.buildMetadataFromCache(record, schema, Map.of(), measured, null);
        assertEquals(
            "the measurement must be served",
            4321L,
            ((Number) composed.sourceMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue()
        );
        assertEquals(
            "and the file's own facts must survive the overlay",
            "fp",
            composed.sourceMetadata().get(ExternalStats.CONFIG_FINGERPRINT_KEY)
        );
        assertEquals(
            "including the read the measurement was taken under",
            "read-a",
            composed.sourceMetadata().get(ExternalStats.READ_CONFIG_FINGERPRINT_KEY)
        );
        assertEquals("the schema is the record's, not the measurement's", schema.size(), composed.schema().size());
    }

    // ===== Dataset identity: what actually separates two formats =====

    /**
     * Two datasets over ONE object read as different formats must not share an address, and the component that
     * separates them is not the one a reader would guess. A reader's identity renders only the recognized
     * settings its config carries, so it holds no format name: over a config carrying no format-specific
     * setting, the CSV and NDJSON readers vend the identical string. What separates the two addresses is the
     * coordinator lane, because {@code format} is one of {@code FileSourceFactory#COORDINATOR_KEYS} and is
     * deliberately not in {@code COORDINATOR_IDENTITY_INERT_KEYS}.
     * <p>
     * Both halves are asserted. If the format key is ever moved into the inert set — as
     * {@code FormatNameResolver#CONFIG_READER} already is, on reasoning that does not hold for the format
     * itself — this fails, and that is the point: without it, dataset A over an object as csv and dataset B
     * over the same object as ndjson collapse to one {@code SchemaCacheKey} and B is served A's columns.
     */
    public void testDatasetIdentitySeparatesTwoFormatsOverOneObject() {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());
        String object = "s3://bucket/data";
        Map<String, Object> asCsv = Map.of(FormatNameResolver.CONFIG_FORMAT, "csv");
        Map<String, Object> asNdjson = Map.of(FormatNameResolver.CONFIG_FORMAT, "ndjson");

        DatasetIdentity csv = resolver.datasetIdentity(object, "s3|eu-west-1", "", asCsv);
        DatasetIdentity ndjson = resolver.datasetIdentity(object, "s3|eu-west-1", "", asNdjson);
        assertThat("two formats over one object must not share a dataset identity", csv, not(equalTo(ndjson)));

        // The lane that does the work, named explicitly so a future reader does not have to re-derive it.
        assertThat(FileSourceFactory.coordinatorIdentity(asCsv), not(equalTo(FileSourceFactory.coordinatorIdentity(asNdjson))));
        // And the lane that does NOT. Asserted on the real readers rather than through the resolver: this
        // fixture registers only a parquet reader, so resolver.formatConfigIdentity would return "" for both
        // formats because neither reader resolves, and comparing "" to "" would prove nothing about either one.
        String csvLane = new CsvFormatReader(blockFactory, "csv", List.of(".csv")).withConfigTrackingConsumedKeys(asCsv).identity();
        String ndjsonLane = new NdJsonFormatReader(Settings.EMPTY, blockFactory, null).withConfigTrackingConsumedKeys(asNdjson).identity();
        assertThat(
            "neither reader's identity carries a format name, which is why the key cannot lean on this lane",
            csvLane,
            equalTo(ndjsonLane)
        );
        // Positive control for the assertion above: a reader's identity is non-empty once its config carries a
        // setting it recognizes, so the equality is about the format name being absent and not about the whole
        // lane being empty for every input.
        assertThat(
            new CsvFormatReader(blockFactory, "csv", List.of(".csv")).withConfigTrackingConsumedKeys(
                Map.of(FormatNameResolver.CONFIG_FORMAT, "csv", "separator", ";")
            ).identity(),
            not(equalTo(""))
        );
    }

    /**
     * Every arm of {@code schemaRecordAnswersTheRead}, asserted directly. The predicate decides whether the
     * read-addressed statistics record is consulted at all, so an arm nobody exercises is an unguarded branch on
     * the warm path — and mutation testing found that the empty-read arm was reached by none of this class's
     * resolve-level cases.
     * <p>
     * The arms, and why each answers:
     * <ul>
     *   <li>no bound read — nothing pins what the record must have measured;</li>
     *   <li>an empty bound read ({@code ReadConfigFingerprint.UNKNOWN}) — {@code StatisticsKey.of} maps it to
     *       {@code UNSTAMPED}, the address this very record already answers from;</li>
     *   <li>a columnar record — never stamped, and no statistics record is ever filed for one, so that address
     *       is a guaranteed miss;</li>
     *   <li>otherwise the stamp decides, matching and not matching.</li>
     * </ul>
     */
    public void testSchemaRecordAnswersTheReadOnEveryArm() {
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));
        SchemaCacheEntry textStamped = stampedEntry(schema, "csv", "read-a");
        SchemaCacheEntry textUnstamped = stampedEntry(schema, "csv", null);
        SchemaCacheEntry columnarUnstamped = stampedEntry(schema, "parquet", null);

        assertTrue("no bound read is answered by any record", ExternalSourceResolver.schemaRecordAnswersTheRead(textStamped, null));
        assertTrue(
            "an empty bound read addresses nothing of its own, so the schema record answers it",
            ExternalSourceResolver.schemaRecordAnswersTheRead(textUnstamped, "")
        );
        assertTrue(
            "a columnar record is never stamped and can have no statistics record",
            ExternalSourceResolver.schemaRecordAnswersTheRead(columnarUnstamped, "read-a")
        );
        assertTrue(
            "a matching stamp means this record already holds the read's measurements",
            ExternalSourceResolver.schemaRecordAnswersTheRead(textStamped, "read-a")
        );
        assertFalse(
            "a differing stamp is the one case that must consult the statistics address",
            ExternalSourceResolver.schemaRecordAnswersTheRead(textStamped, "read-b")
        );
        assertFalse(
            "and so is an absent stamp on a text record",
            ExternalSourceResolver.schemaRecordAnswersTheRead(textUnstamped, "read-b")
        );
    }

    /** A per-file schema record of the given source type, stamped with {@code readConfig} when non-null. */
    private static SchemaCacheEntry stampedEntry(List<DatasetField> schema, String sourceType, @Nullable String readConfig) {
        Map<String, Object> metadata = new HashMap<>();
        if (readConfig != null) {
            metadata.put(ExternalStats.READ_CONFIG_FINGERPRINT_KEY, readConfig);
        }
        return SchemaCacheEntry.from(schema, sourceType, "s3://bucket/data/f." + sourceType, metadata, Map.of());
    }

    /**
     * A warm DEFERRED first-file-wins resolve must keep every per-file footer statistic, so split discovery
     * does not re-open a footer it has already read.
     * <p>
     * The schema record carries statistics of its own: {@code SchemaCacheEntry.from} embeds whatever the reader
     * reported at mint, and for a columnar file that is the footer metadata - the ONLY statistics such a file
     * ever has, because nothing on those rails publishes through the capture sink, so no statistics record is
     * ever written for one. A composition that short-circuits when the statistics store misses therefore
     * discards them all. That is exactly what it did, and nothing in the tree caught it.
     * <p>
     * Inject the defect by returning null from {@code fileStatisticsFromCache} when
     * {@code cached.statistics() == null}: this goes from 3 to 0.
     */
    public void testAWarmDeferredColumnarResolveKeepsItsCachedFooterStatistics() throws Exception {
        ThreeFileStats stats = threeFileStats();
        StubStorageProvider storageProvider = new StubStorageProvider(Map.of(PREFIX, threeFileListing()), stats.schemas());
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            AtomicInteger reads = new AtomicInteger();
            ExternalSourceResolver resolver = buildStatsResolver(storageProvider, stats, reads, cacheService);
            Map<String, Object> config = configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS);
            assertNotNull(soleResolvedSource(resolveFfwWithConfig(resolver, Set.of(GLOB), config), GLOB));
            int readsAfterCold = reads.get();
            assertTrue("premise: the cold eager resolve read every footer", readsAfterCold >= 3);
            ExternalSourceResolution.ResolvedSource warm = soleResolvedSource(resolveFfwWithConfig(resolver, Set.of(), config), GLOB);
            assertNotNull(warm);
            assertEquals("the warm deferred resolve must read no footer", readsAfterCold, reads.get());
            int withStats = 0;
            for (Map.Entry<StoragePath, SchemaReconciliation.FileSchemaInfo> e : warm.schemaMap().entrySet()) {
                if (e.getValue().statistics() != null) {
                    withStats++;
                }
            }
            assertEquals("every per-file entry must carry its cached footer statistics on the warm deferred resolve", 3, withStats);
        }
    }

    /**
     * A warm columnar resolve must book no statistics-store miss.
     * <p>
     * A columnar record is never stamped with a read configuration and no statistics record is ever written for
     * one, so asking for that address is a guaranteed miss on every file. {@code Cache#get} counts an absent
     * key, so the cost is a per-file distortion of the ratio an operator reads to size the store - on the
     * format that dominates.
     * <p>
     * Asserted on {@code statistics_cache.misses}, which is where the lookup lands. The single-file case below
     * is the other half: the gate lives inside {@code cachedStatistics}, and a glob and a lone file reach it
     * by different rails.
     */
    public void testAWarmColumnarResolveBooksNoStatisticsStoreMiss() throws Exception {
        String glob = "s3://bucket/data/*.parquet";
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER), attr("y", DataType.KEYWORD));
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        List<StorageEntry> listing = new ArrayList<>();
        for (String n : List.of("a", "b", "c")) {
            schemas.put("s3://bucket/data/" + n + ".parquet", schema);
            listing.add(entry("s3://bucket/data/" + n + ".parquet", 100));
        }
        CountingStorageProvider provider = new CountingStorageProvider(Map.of("s3://bucket/data/", listing), schemas);
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver resolver = createResolverWithCache(provider, schemas, cacheService);
            assertNotNull(soleResolvedSource(resolveWith(resolver, glob, Map.of(), FormatReader.SchemaResolution.FIRST_FILE_WINS), glob));
            long coldMisses = ((Number) cacheService.usageStats().get("statistics_cache.misses")).longValue();
            assertNotNull(soleResolvedSource(resolveWith(resolver, glob, Map.of(), FormatReader.SchemaResolution.FIRST_FILE_WINS), glob));
            long warmMisses = ((Number) cacheService.usageStats().get("statistics_cache.misses")).longValue();
            assertEquals(
                "a warm columnar resolve must book no statistics-store miss (cold=" + coldMisses + " warm=" + warmMisses + ")",
                coldMisses,
                warmMisses
            );
        }
    }

    /**
     * The single-file half of the case above, and the one that was unguarded. {@code resolveSingleFileSource}
     * reaches {@code cachedStatistics} on a path {@code GlobExpander.isMultiFile} calls single, so a lone
     * {@code .parquet} never passes through the glob rail the sibling exercises. Both sites now consult
     * {@code publishesScanDerivedStatistics} because the gate moved inside the lookup rather than sitting at
     * each call site.
     * <p>
     * Inject the defect by dropping the {@code publishesScanDerivedStatistics} arm of
     * {@code cachedStatistics}: the warm resolve then asks for {@code StatisticsKey.UNSTAMPED}, where nothing
     * is ever filed for a columnar file, and {@code Cache#get} counts the absent key.
     */
    public void testAWarmSingleFileColumnarResolveBooksNoStatisticsStoreMiss() throws Exception {
        String file = "s3://bucket/data/a.parquet";
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER), attr("y", DataType.KEYWORD));
        Map<String, List<DatasetField>> schemas = Map.of(file, schema);
        CountingStorageProvider provider = new CountingStorageProvider(Map.of("s3://bucket/data/", List.of(entry(file, 100))), schemas);
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver resolver = createResolverWithCache(provider, schemas, cacheService);
            assertNotNull(soleResolvedSource(resolveWith(resolver, file, Map.of(), FormatReader.SchemaResolution.FIRST_FILE_WINS), file));
            long coldMisses = ((Number) cacheService.usageStats().get("statistics_cache.misses")).longValue();
            assertNotNull(soleResolvedSource(resolveWith(resolver, file, Map.of(), FormatReader.SchemaResolution.FIRST_FILE_WINS), file));
            long warmMisses = ((Number) cacheService.usageStats().get("statistics_cache.misses")).longValue();
            assertEquals(
                "a warm single-file columnar resolve must book no statistics-store miss (cold=" + coldMisses + " warm=" + warmMisses + ")",
                coldMisses,
                warmMisses
            );
        }
    }

    // ===== Empty resolution =====

    public void testEmptyPathListReturnsEmptyResolution() throws Exception {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(), Map.of(), future);
        ExternalSourceResolution resolution = future.actionGet();
        assertTrue(resolution.isEmpty());
    }

    public void testNullPathListReturnsEmptyResolution() throws Exception {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, null, Map.of(), future);
        ExternalSourceResolution resolution = future.actionGet();
        assertTrue(resolution.isEmpty());
    }

    // ===== Format claiming: unrecognized / absent extensions =====

    /**
     * An explicit {@code format} names the reader directly, so it must claim files whose extension says nothing —
     * on the MULTI-FILE path as well as the single-file one. Every glob, prefix and comma-list resolves through
     * {@code resolveSingleSourceAsync}, which selected factories with the path-only {@code canHandle(path)} and so
     * discarded the caller's config: {@code format} was honored for one concrete file and silently a no-op for every
     * glob. A real dataset of {@code .log.gz} objects was therefore unreadable no matter how it was configured.
     * {@code FileSourceFactoryTests#testCanHandleWithExplicitFormatIsAuthoritativeRegardlessOfObjectName} pins the
     * factory-level contract; this pins the resolver actually invoking it.
     */
    public void testExplicitFormatClaimsUnrecognizedExtensionOnMultiFileGlob() throws Exception {
        List<DatasetField> schema = List.of(attr("srcaddr", DataType.KEYWORD), attr("bytes", DataType.LONG));
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/vpcflow/a.log.gz", schema);
        schemasByPath.put("s3://bucket/vpcflow/b.log.gz", schema);

        List<StorageEntry> listing = List.of(entry("s3://bucket/vpcflow/a.log.gz", 100), entry("s3://bucket/vpcflow/b.log.gz", 200));

        ExternalSourceResolution resolution = resolveMultiFileWithConfig(
            "s3://bucket/vpcflow/*",
            schemasByPath,
            listing,
            // "parquet" is the format the test plugin registers; the point is that it is named explicitly
            // rather than inferred, over objects whose own extension resolves to nothing.
            Map.of("format", "parquet")
        );

        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/vpcflow/*");
        assertNotNull("explicit format must claim unrecognized extensions on the multi-file path", resolved);
        assertEquals(List.of("srcaddr", "bytes"), resolved.metadata().schema().stream().map(DatasetField::name).toList());
    }

    /**
     * Without a format, a glob whose object name implies no registered format ({@code vpcflow/*}) is refused
     * from the resource pattern alone — detection does not walk the listing. The message tells the caller
     * to set {@code format} or split datasets.
     */
    public void testMultiFileGlobWithoutFormatReportsUnreadableExtension() {
        Map<String, List<DatasetField>> schemasByPath = Map.of("s3://bucket/vpcflow/a.log.gz", List.of(attr("a", DataType.KEYWORD)));
        List<StorageEntry> listing = List.of(entry("s3://bucket/vpcflow/a.log.gz", 100));

        Exception e = expectThrows(
            Exception.class,
            () -> resolveMultiFileWithConfig("s3://bucket/vpcflow/*", schemasByPath, listing, Map.of())
        );

        assertEquals("an unreadable extension is a client error, not a server fault", RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
        assertThat(e.getMessage(), containsString(FormatNameResolver.ambiguousDatasetFormatMessage()));
        assertThat(e.getMessage(), not(containsString("WITH")));
        assertThat(e.getMessage(), not(containsString("plugin is installed")));
    }

    /**
     * The extensionless branch of the same failure — a glob that names no format, with a listing of a
     * non-hidden extensionless object. Fail-closed from the pattern; listing is not consulted to vote.
     */
    public void testMultiFileGlobWithoutFormatReportsMissingExtension() {
        Map<String, List<DatasetField>> schemasByPath = Map.of("s3://bucket/vpcflow/bare_prefix", List.of(attr("a", DataType.KEYWORD)));
        List<StorageEntry> listing = List.of(entry("s3://bucket/vpcflow/bare_prefix", 0));

        Exception e = expectThrows(
            Exception.class,
            () -> resolveMultiFileWithConfig("s3://bucket/vpcflow/*", schemasByPath, listing, Map.of())
        );

        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
        assertThat(e.getMessage(), containsString(FormatNameResolver.ambiguousDatasetFormatMessage()));
    }

    /**
     * When the listing contains only non-data objects (e.g. {@code _SUCCESS} markers), the glob expansion filter
     * removes them all and the resolver reports that no files matched rather than failing on an unreadable extension.
     * The glob itself implies no format, so an explicit format is required to reach listing.
     */
    public void testMultiFileGlobWithOnlyLitterReportsNoFiles() {
        Map<String, List<DatasetField>> schemasByPath = Map.of("s3://bucket/vpcflow/_SUCCESS", List.of(attr("a", DataType.KEYWORD)));
        List<StorageEntry> listing = List.of(entry("s3://bucket/vpcflow/_SUCCESS", 0));

        Exception e = expectThrows(
            Exception.class,
            () -> resolveMultiFileWithConfig("s3://bucket/vpcflow/*", schemasByPath, listing, Map.of("format", "csv"))
        );

        assertThat(e.getMessage(), containsString("Glob pattern matched no files"));
        // A failed resolve delivers no notices, so the one that explains the empty listing rides the message.
        // The prefix is shown as its last segment only (no storage URI leak).
        assertThat(e.getMessage(), containsString("1 of 1 objects matching the resource under [vpcflow]"));
        assertThat(e.getMessage(), containsString("excluded by the [file_exclusions] dataset setting"));
        assertThat(e.getMessage(), containsString("for example [_SUCCESS] which matched entry [**/_*]"));
        assertThat(e.getMessage(), not(containsString("s3://")));
    }

    /**
     * A comma list whose segments each list only excluded objects raises one exclusion notice per segment, each naming
     * its own prefix, so exact-text deduplication alone would deliver one warning per segment. The listing channel is
     * capped like the metadata channel, with a single overflow marker after everything else. One segment matches a
     * file, so the resolve succeeds and the notices are delivered. Prefix globs imply no format, so parquet is declared
     * the same way a PUT of {@code pN/*} would have to.
     */
    public void testListingNoticesAreCapped() throws Exception {
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
        List<String> segments = excludedOnlySegments(listingsByPrefix);
        schemasByPath.put("s3://bucket/data/a.parquet", List.of(attr("id", DataType.INTEGER)));
        listingsByPrefix.put("s3://bucket/data/", List.of(entry("s3://bucket/data/a.parquet", 100)));
        segments.add("s3://bucket/data/*");

        ExternalSourceResolution resolution = resolveResourceWithConfig(
            String.join(",", segments),
            schemasByPath,
            listingsByPrefix,
            Map.of("format", "parquet")
        );

        List<String> warnings = resolution.warnings();
        assertEquals(SkipWarnings.MAX_ADDED_WARNINGS + 1, warnings.size());
        for (String warning : warnings.subList(0, SkipWarnings.MAX_ADDED_WARNINGS)) {
            assertThat(warning, containsString("excluded by the [file_exclusions] dataset setting"));
        }
        assertEquals(SkipWarnings.overflowMessage(), warnings.get(SkipWarnings.MAX_ADDED_WARNINGS));
    }

    /**
     * Listing notices and schema notices are separate channels: a comma list with more excluded-only segments than the
     * cap raises one exclusion notice per segment, and the notice that the user's numbers came back as strings must
     * still be delivered.
     */
    public void testListingNoticesDoNotStarveSchemaNotices() throws Exception {
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
        List<String> segments = excludedOnlySegments(listingsByPrefix);
        // The matching segment's two files disagree on the type, so reconciliation widens [id] to keyword.
        schemasByPath.put("s3://bucket/data/a.parquet", List.of(attr("id", DataType.INTEGER)));
        schemasByPath.put("s3://bucket/data/b.parquet", List.of(attr("id", DataType.KEYWORD)));
        listingsByPrefix.put(
            "s3://bucket/data/",
            List.of(entry("s3://bucket/data/a.parquet", 100), entry("s3://bucket/data/b.parquet", 100))
        );
        segments.add("s3://bucket/data/*");

        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.UNION_BY_NAME));
        config.put("format", "parquet");
        ExternalSourceResolution resolution = resolveResourceWithConfig(
            String.join(",", segments),
            schemasByPath,
            listingsByPrefix,
            config
        );

        List<String> warnings = resolution.warnings();
        assertThat(warnings, hasItem(containsString("Columns whose type differs between files are read as [keyword]")));
        assertEquals(
            "the listing channel is still capped on its own",
            SkipWarnings.MAX_ADDED_WARNINGS,
            warnings.stream().filter(w -> w.contains("excluded by the [file_exclusions]")).count()
        );
        assertEquals(SkipWarnings.overflowMessage(), warnings.get(warnings.size() - 1));
    }

    /**
     * More segments than {@link SkipWarnings#MAX_ADDED_WARNINGS}, each under its own prefix and listing only an excluded
     * {@code _SUCCESS} marker, so each carries a distinct exclusion notice on its empty listing.
     */
    private static List<String> excludedOnlySegments(Map<String, List<StorageEntry>> listingsByPrefix) {
        List<String> segments = new ArrayList<>();
        for (int i = 0; i < SkipWarnings.MAX_ADDED_WARNINGS + 5; i++) {
            String prefix = "s3://bucket/p" + i + "/";
            listingsByPrefix.put(prefix, List.of(entry(prefix + "_SUCCESS", 0)));
            segments.add(prefix + "*");
        }
        return segments;
    }

    /**
     * A client error must keep its status even when something between the throw and the boundary wrapped it.
     * Resolution on the cacheable rail runs inside {@code Cache#computeIfAbsent}, which reports a loader failure
     * as an {@code ExecutionException} -- so the same unreadable object answered 400 on one provider and 500 on
     * another, purely because one was cacheable. Recovering the client error from the cause chain at the boundary
     * is deliberately general: it holds for any wrapper, including ones introduced after this test was written,
     * which is what makes it a gate rather than an audit of today's call sites.
     */
    public void testAClientErrorKeepsItsStatusThroughAWrapper() {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());
        // IAE message contains a storage URI — classify() must suppress it.
        IllegalArgumentException original = new IllegalArgumentException("Cannot determine how to read [s3://b/x.log.gz]");

        RuntimeException mapped = resolver.mapResolveFailure("s3://b/x.log.gz", new ExecutionException("wrapped", original));

        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(mapped));
        assertThat(mapped, instanceOf(IllegalArgumentException.class));
        assertNull(mapped.getCause());
        assertEquals("Failed to resolve external source [x.log.gz] (IllegalArgumentException)", mapped.getMessage());
    }

    /**
     * A client error whose message names no location keeps it verbatim, with neither a condition prefix nor its
     * type changed. Only its cause is dropped, since that may name the location.
     */
    public void testASafeClientErrorKeepsItsMessageButNotItsCause() {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());
        IllegalArgumentException bare = new IllegalArgumentException("Row [3] of [x.csv] has [3] columns");
        assertSame(bare, resolver.mapResolveFailure("s3://b/x.csv", bare));

        IllegalArgumentException chained = new IllegalArgumentException(
            "Row [3] of [x.csv] has [3] columns",
            new IOException("reading s3://secret-bucket/x.csv")
        );
        RuntimeException mapped = resolver.mapResolveFailure("s3://secret-bucket/x.csv", chained);

        assertThat(mapped, instanceOf(IllegalArgumentException.class));
        assertEquals("Row [3] of [x.csv] has [3] columns", mapped.getMessage());
        assertNull(mapped.getCause());
    }

    /**
     * The REST layer renders suppressed failures as well as the cause, so a safe client error carrying one is rebuilt too.
     */
    public void testASafeClientErrorDropsItsSuppressedFailures() {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());
        IllegalArgumentException withSuppressed = new IllegalArgumentException("Row [3] of [x.csv] has [3] columns");
        withSuppressed.addSuppressed(new IOException("reading s3://secret-bucket/y.csv"));

        RuntimeException mapped = resolver.mapResolveFailure("s3://secret-bucket/x.csv", withSuppressed);

        assertNotSame(withSuppressed, mapped);
        assertThat(mapped, instanceOf(IllegalArgumentException.class));
        assertEquals("Row [3] of [x.csv] has [3] columns", mapped.getMessage());
        assertEquals(0, mapped.getSuppressed().length);
    }

    private static final String IAM_DENIAL = "User: arn:aws:sts::123456789012:assumed-role/reader/session is not authorized to "
        + "perform: s3:GetObject on resource: \"arn:aws:s3:::bucket/key\" with an explicit deny in an identity-based policy";

    /** Stands in for construction inside a class the esql test classpath does not have (a storage SDK, a format library). */
    private static <T extends Throwable> T builtBy(String className, T t) {
        t.setStackTrace(new StackTraceElement[] { new StackTraceElement(className, "build", null, 1) });
        return t;
    }

    private static <T extends Throwable> T builtBySdk(T t) {
        return builtBy("software.amazon.awssdk.services.s3.model.S3Exception$BuilderImpl", t);
    }

    /**
     * A storage client's message relays what the remote said (an IAM denial names the principal and the resource) and
     * names no URI or host, so every resolution arm keys on where it was built: the IAE arm, the I/O arm, and an IAE
     * whose message was copied from {@link ExternalFailures#rootDetail} as {@code FileSourceFactory} does.
     */
    public void testAStorageClientMessageIsWithheldAtResolution() {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());

        RuntimeException iae = resolver.mapResolveFailure(
            "s3://b/x.csv",
            new ExecutionException(builtBySdk(new IllegalArgumentException(IAM_DENIAL)))
        );
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(iae));
        assertEquals("Failed to resolve external source [x.csv] (IllegalArgumentException)", iae.getMessage());

        RuntimeException io = resolver.mapResolveFailure("s3://b/x.csv", new ExecutionException(builtBySdk(new IOException(IAM_DENIAL))));
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(io));
        assertThat(io.getMessage(), not(containsString("arn:aws")));
        assertNull(io.getCause());

        IOException sdkIo = builtBySdk(new IOException(IAM_DENIAL));
        RuntimeException copied = resolver.mapResolveFailure(
            "s3://b/x.csv",
            new ExecutionException(new IllegalArgumentException(ExternalFailures.rootDetail(sdkIo), sdkIo))
        );
        assertThat(copied.getMessage(), not(containsString("arn:aws")));
        assertNull(copied.getCause());
    }

    /**
     * A format library's message describes the file, not who read it, and is what the user needs to fix it: the IAE
     * arm, the I/O arm and a {@code FileSourceFactory}-style copy all keep it.
     */
    public void testAFormatLibraryMessageIsKeptAtResolution() {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());
        String magic = "file is not a Parquet file. Expected magic number at tail, but found [1, 2, 3, 4]";

        RuntimeException iae = resolver.mapResolveFailure(
            "s3://b/x.parquet",
            new ExecutionException(builtBy("org.apache.parquet.hadoop.ParquetFileReader", new IllegalArgumentException(magic)))
        );
        assertEquals(magic, iae.getMessage());

        IOException footer = builtBy("org.apache.parquet.hadoop.ParquetFileReader", new IOException(magic));
        RuntimeException io = resolver.mapResolveFailure("s3://b/x.parquet", new ExecutionException(footer));
        assertThat(io.getMessage(), containsString(magic));

        RuntimeException copied = resolver.mapResolveFailure(
            "s3://b/x.parquet",
            new ExecutionException(new IllegalArgumentException(ExternalFailures.rootDetail(footer), footer))
        );
        assertEquals(magic, copied.getMessage());
    }

    /**
     * The admin's WARN names what the storage client said, since the response does not, but at most once per interval
     * across the node: anyone who can query a failing dataset can repeat the failure.
     */
    public void testAWithheldResolveCauseReachesWarnAtMostOncePerInterval() {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());
        String path = "s3://secret-bucket/private/x.csv";
        IOException failure = new IOException("Access denied", builtBySdk(new RuntimeException(IAM_DENIAL)));
        AtomicInteger warns = new AtomicInteger();
        AtomicInteger withReason = new AtomicInteger();

        MockLog.assertThatLogger(() -> {
            for (int i = 0; i < 10; i++) {
                resolver.mapResolveFailure(path, new ExecutionException(failure));
            }
        }, ExternalSourceResolver.class, new MockLog.LoggingExpectation() {
            @Override
            public void match(LogEvent event) {
                if (event.getLevel().equals(Level.WARN)) {
                    warns.incrementAndGet();
                    if (event.getMessage().getFormattedMessage().contains("arn:aws")) {
                        withReason.incrementAndGet();
                    }
                }
            }

            @Override
            public void assertMatched() {
                assertEquals("every failure still names its location at WARN", 10, warns.get());
                assertThat("the remote's sentence reaches WARN at most once", withReason.get(), lessThan(2));
            }
        });
    }

    /**
     * The user's message omits the location, so the admin's WARN names it, on one line: the stack trace is at DEBUG.
     */
    @TestLogging(value = "org.elasticsearch.xpack.esql.datasources.ExternalSourceResolver:DEBUG", reason = "asserts the DEBUG trace")
    public void testAClientResolveFailureIsLoggedAsOneWarnLineNamingTheLocation() {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());
        String path = "s3://secret-bucket/private/x.csv";
        IOException failure = new IOException("Object not found");
        String logger = ExternalSourceResolver.class.getCanonicalName();

        MockLog.assertThatLogger(
            () -> resolver.mapResolveFailure(path, new ExecutionException(failure)),
            ExternalSourceResolver.class,
            new MockLog.SeenEventExpectation(
                "one line",
                logger,
                Level.WARN,
                "Failed to resolve external source [" + path + "]: Object not found"
            ),
            new MockLog.SeenEventExpectation("trace", logger, Level.DEBUG, "Failed to resolve external source [" + path + "]"),
            new MockLog.LoggingExpectation() {
                private boolean traceAtWarn;

                @Override
                public void match(LogEvent event) {
                    if (event.getLevel().equals(Level.WARN) && event.getThrown() != null) {
                        traceAtWarn = true;
                    }
                }

                @Override
                public void assertMatched() {
                    assertFalse("the WARN must not carry the stack trace", traceAtWarn);
                }
            }
        );
    }

    public void testDatasetContextIsAppendedToACopyOfAClientError() {
        IllegalArgumentException shared = new IllegalArgumentException("Row [3] of [x.csv] has [3] columns");

        RuntimeException annotated = ExternalSourceResolver.withDatasetContext(
            shared,
            Map.of("dataset", "tmax", "datasource", "noaa", "type", "s3")
        );

        assertNotSame(shared, annotated);
        assertEquals("Row [3] of [x.csv] has [3] columns in dataset [tmax] from data source [noaa] (s3)", annotated.getMessage());
        assertEquals("Row [3] of [x.csv] has [3] columns", shared.getMessage());
    }

    /**
     * A context without names yields no label; the failure passes through rather than failing the listener.
     */
    public void testEmptyDatasetContextLeavesAClientErrorUnchanged() {
        IllegalArgumentException failure = new IllegalArgumentException("Row [3] of [x.csv] has [3] columns");

        assertSame(failure, ExternalSourceResolver.withDatasetContext(failure, Map.of()));
        assertSame(failure, ExternalSourceResolver.withDatasetContext(failure, Map.of("dataset", "", "type", "s3")));
        assertSame(failure, ExternalSourceResolver.withDatasetContext(failure, null));
    }

    /**
     * The factory loop wraps every factory failure in an {@link IllegalArgumentException}. A typed client failure
     * inside that wrapper must surface with its own condition, not be re-typed by the wrapper.
     */
    public void testATypedClientFailureIsNotShadowedByTheFactoryWrapper() {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());
        ExternalClientException denied = new ExternalClientException(
            Condition.ACCESS_DENIED,
            StoragePath.of("s3://secret-bucket/x.parquet"),
            "HTTP 403",
            "",
            new RuntimeException("Access Denied: secret-bucket")
        );
        IllegalArgumentException wrapper = new IllegalArgumentException(denied.getMessage(), denied);

        RuntimeException mapped = resolver.mapResolveFailure("s3://secret-bucket/x.parquet", new ExecutionException(wrapper));

        assertThat(mapped, instanceOf(ExternalClientException.class));
        assertEquals(Condition.ACCESS_DENIED, ((ExternalClientException) mapped).condition());
        assertEquals(denied.getMessage(), mapped.getMessage());
        assertNull(mapped.getCause());
    }

    public void testCredentialsExpiredKeepsIts400ThroughAWrapper() {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());
        String path = "s3://b/x.parquet";
        // Providers no longer embed the storage path in the message; only the refresh hint appears.
        ExternalCredentialsExpiredException expired = new ExternalCredentialsExpiredException(StoragePath.NONE, "", "");

        RuntimeException mapped = resolver.mapResolveFailure(path, new ExecutionException(expired));

        assertThat(mapped, instanceOf(ExternalCredentialsExpiredException.class));
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(mapped));
        assertThat(mapped.getMessage(), containsString("Refresh the data source credentials"));
        assertThat("storage path must not be exposed", mapped.getMessage(), not(containsString(path)));
    }

    public void testCredentialsExpiredRawStays400() {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());
        // Providers no longer embed the storage path in the message.
        ExternalCredentialsExpiredException expired = new ExternalCredentialsExpiredException(StoragePath.NONE, "", "");

        RuntimeException mapped = resolver.mapResolveFailure("s3://b/k", expired);

        assertThat(mapped, instanceOf(ExternalCredentialsExpiredException.class));
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(mapped));
        assertThat(mapped.getMessage(), containsString("Refresh the data source credentials"));
    }

    /**
     * The store's own unavailable message already names the object, so the 503 wrapper must not name it again.
     * The message-content assertions elsewhere pass either way; only the count discriminates.
     */
    public void testTheUnavailableArmNamesThePathOnce() {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());
        String path = "s3://b/x.parquet";
        ExternalUnavailableException store = new ExternalUnavailableException(
            Condition.STORE_UNAVAILABLE,
            StoragePath.of(path),
            "HTTP 503",
            "",
            false,
            0L
        );

        RuntimeException mapped = resolver.mapResolveFailure(path, new ExecutionException(store));

        assertEquals(RestStatus.SERVICE_UNAVAILABLE, ExceptionsHelper.status(mapped));
        assertEquals(
            "the object is named once, not once by the store and again by the wrapper",
            mapped.getMessage().indexOf(path),
            mapped.getMessage().lastIndexOf(path)
        );
    }

    /**
     * A fault with no arm of its own falls to the terminal 500. Unchecked SDK failures land here and may name the
     * bucket, so nothing is chained into the user's {@code caused_by}; the root message is forwarded only when it
     * names no storage location, read through the cache's {@code ExecutionException}.
     */
    public void testTheTerminalArmDoesNotChainTheCause() {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());

        RuntimeException mapped = resolver.mapResolveFailure(
            "s3://b/x.parquet",
            new ExecutionException(new IllegalStateException("broken"))
        );
        assertEquals(RestStatus.INTERNAL_SERVER_ERROR, ExceptionsHelper.status(mapped));
        assertNull(mapped.getCause());
        assertThat(mapped.getMessage(), containsString("broken"));
        assertThat(mapped.getMessage(), not(containsString("java.lang.")));

        RuntimeException leaky = resolver.mapResolveFailure(
            "s3://b/x.parquet",
            new ExecutionException(new IllegalStateException("Unable to execute request to s3://secret-bucket/k"))
        );
        assertNull(leaky.getCause());
        assertThat(leaky.getMessage(), not(containsString("secret-bucket")));
        assertThat(leaky.getMessage(), containsString("IllegalStateException"));
    }

    /**
     * Typed storage failures chain the raw SDK exception, whose message names the bucket, and a cache loader's
     * failure reaches every concurrent waiter as the same instance. The resolver hands each caller its own copy with
     * no cause, so annotating it with one query's dataset context cannot leak into another query's error.
     */
    public void testATypedFailureIsDetachedAndCopied() {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());
        ExternalUnavailableException shared = new ExternalUnavailableException(
            Condition.STORE_THROTTLED,
            StoragePath.of("s3://secret-bucket/private/x.parquet"),
            "HTTP 503",
            "",
            true,
            1500L,
            new RuntimeException("SlowDown: secret-bucket.s3.amazonaws.com")
        );
        String originalMessage = shared.getMessage();

        RuntimeException mapped = resolver.mapResolveFailure("s3://secret-bucket/private/x.parquet", new ExecutionException(shared));

        ExternalUnavailableException copy = (ExternalUnavailableException) mapped;
        assertNotSame(shared, copy);
        assertNull("the SDK cause must not reach caused_by", copy.getCause());
        assertEquals(originalMessage, copy.getMessage());
        assertEquals(Condition.STORE_THROTTLED, copy.condition());
        assertEquals("x.parquet", copy.objectName());
        assertTrue(copy.throttling());
        assertEquals(1500L, copy.retryAfterMs());
        assertEquals(RestStatus.SERVICE_UNAVAILABLE, ExceptionsHelper.status(copy));

        copy.setDatasetContext("ds_a", "src_a", "s3");
        assertThat(copy.getMessage(), containsString("in dataset [ds_a]"));
        assertEquals("the shared instance must not be annotated", originalMessage, shared.getMessage());
    }

    /**
     * An IOException buried in the cache's {@code ExecutionException} must be a 400: a missing object or
     * access-denied is the caller's fault regardless of which rail (cacheable vs non-cacheable) the resolution
     * ran on.
     */
    public void testAnIoErrorKeepsIts400ThroughAWrapper() {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());
        IOException original = new IOException("External data object not found");
        // Cache#computeIfAbsent wraps loader failures with new ExecutionException(cause), which uses
        // cause.toString() as its message — so rootDetail() can see through it to the IOException message.
        ExecutionException wrapper = new ExecutionException(original);

        RuntimeException mapped = resolver.mapResolveFailure("s3://b/x.parquet", wrapper);

        assertEquals(
            "a missing object is a client error on the cacheable path too",
            RestStatus.BAD_REQUEST,
            ExceptionsHelper.status(mapped)
        );
        assertThat(mapped.getMessage(), containsString("Failed to get external data metadata"));
        assertThat(mapped.getMessage(), not(containsString("s3://b/x.parquet")));
        // The diagnosis is kept when it names no location, read through the wrapper's toString()-derived message.
        assertThat(mapped.getMessage(), containsString("External data object not found"));
        assertThat(mapped.getMessage(), not(containsString("java.io.")));
        assertNull(mapped.getCause());
    }

    public void testAnIoErrorNamingTheLocationLosesItsMessage() {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());
        ExecutionException wrapper = new ExecutionException(new IOException("Unable to read s3://secret-bucket/dir/x.parquet"));

        RuntimeException mapped = resolver.mapResolveFailure("s3://secret-bucket/dir/x.parquet", wrapper);

        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(mapped));
        assertThat(mapped.getMessage(), containsString("x.parquet"));
        assertThat(mapped.getMessage(), not(containsString("secret-bucket")));
        assertThat(mapped.getMessage(), not(containsString("dir/")));
        assertNull(mapped.getCause());
    }

    /**
     * An {@link ExternalClientException} buried in the cache's {@code ExecutionException} must keep its 400.
     * Storage connectors raise {@code ExternalClientException} (not {@code IOException}) for access-denied and
     * object-not-found; without an explicit arm the exception fell through to the terminal 500 branch.
     */
    public void testAnExternalClientExceptionKeepsIts400ThroughAWrapper() {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());
        ExternalClientException original = new ExternalClientException(
            ExternalClientException.Condition.OBJECT_NOT_FOUND,
            StoragePath.of("s3://b/x.parquet"),
            "",
            "",
            null
        );
        ExecutionException wrapper = new ExecutionException(original);

        RuntimeException mapped = resolver.mapResolveFailure("s3://b/x.parquet", wrapper);

        assertThat(mapped, instanceOf(ExternalClientException.class));
        assertEquals("the original diagnosis must be surfaced, not a re-wrap", original.getMessage(), mapped.getMessage());
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(mapped));
    }

    /**
     * A breaker trip keeps its 429 through a wrapper. It carries its own status like the outage and rejection
     * cases, so recovering only the client error would have left this one masked as a 500 the moment a cache
     * loader wrapped it.
     */
    public void testABreakerTripKeepsIts429ThroughAWrapper() {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());
        CircuitBreakingException original = new CircuitBreakingException("over limit", 100, 50, CircuitBreaker.Durability.TRANSIENT);

        RuntimeException mapped = resolver.mapResolveFailure("s3://b/x.parquet", new ExecutionException("wrapped", original));

        assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(mapped));
        assertSame(original, mapped);
    }

    /**
     * A rejection or breaker that carries a storage-client cause keeps its 429, and drops the cause: the REST layer
     * would otherwise render the remote's refusal under {@code caused_by}.
     */
    public void testARejectionOrBreakerWithAStorageCauseIsDetached() {
        ExternalSourceResolver resolver = createResolver(Map.of(), Map.of());
        String iam = "User: arn:aws:sts::123456789012:assumed-role/reader/session is not authorized";

        EsRejectedExecutionException rejected = new EsRejectedExecutionException("Interrupted while acquiring permit", true);
        rejected.initCause(builtBySdk(new RuntimeException(iam)));
        RuntimeException mappedRejected = resolver.mapResolveFailure("s3://b/x.parquet", new ExecutionException(rejected));
        assertThat(mappedRejected, instanceOf(EsRejectedExecutionException.class));
        assertNull(mappedRejected.getCause());
        assertTrue(((EsRejectedExecutionException) mappedRejected).isExecutorShutdown());
        assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(mappedRejected));

        CircuitBreakingException breaking = new CircuitBreakingException("over limit", 100, 50, CircuitBreaker.Durability.TRANSIENT);
        breaking.initCause(builtBySdk(new RuntimeException(iam)));
        RuntimeException mappedBreaking = resolver.mapResolveFailure("s3://b/x.parquet", new ExecutionException(breaking));
        assertThat(mappedBreaking, instanceOf(CircuitBreakingException.class));
        assertNull(mappedBreaking.getCause());
        assertEquals(100, ((CircuitBreakingException) mappedBreaking).getBytesWanted());
        assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(mappedBreaking));

        TaskCancelledException cancelled = new TaskCancelledException("cancelled");
        cancelled.initCause(builtBySdk(new RuntimeException(iam)));
        RuntimeException mappedCancelled = resolver.mapResolveFailure("s3://b/x.parquet", cancelled);
        assertThat(mappedCancelled, instanceOf(TaskCancelledException.class));
        assertNull(mappedCancelled.getCause());
    }

    /**
     * A bare compression suffix implies no data format. Query-time {@code datasetFormat} refuses before
     * the registry's codec diagnosis; set {@code format} or use an inner extension such as {@code .csv.gz}.
     */
    public void testBareCompressionSuffixIsDiagnosedAsCodecNotFormat() {
        Map<String, List<DatasetField>> schemasByPath = Map.of("s3://bucket/dump/archive.gz", List.of(attr("a", DataType.KEYWORD)));

        Exception e = expectThrows(Exception.class, () -> resolveSingleFile("s3://bucket/dump/archive.gz", schemasByPath));

        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
        assertThat(e.getMessage(), containsString(FormatNameResolver.ambiguousDatasetFormatMessage()));
        assertThat(e.getMessage(), not(containsString("s3://bucket")));
    }

    /**
     * An unrecognized trailing extension implies no dataset format. The two-segment codec diagnosis is
     * preserved on {@link FormatNameResolver#resolveReader}; this rail fails closed at {@code datasetFormat}.
     */
    public void testDottedStemReportsOnlyTheTrailingExtension() {
        Map<String, List<DatasetField>> schemasByPath = Map.of(
            "s3://bucket/dump/2026.07.26.data.xyz",
            List.of(attr("a", DataType.KEYWORD))
        );

        Exception e = expectThrows(Exception.class, () -> resolveSingleFile("s3://bucket/dump/2026.07.26.data.xyz", schemasByPath));

        assertThat(e.getMessage(), containsString(FormatNameResolver.ambiguousDatasetFormatMessage()));
    }

    /**
     * The anchor resolve under FIRST_FILE_WINS is a separate route into the async factory selection from the
     * per-file fan-out that {@link #testExplicitFormatClaimsUnrecognizedExtensionOnMultiFileGlob} exercises
     * (it resolves one anchor rather than every file), so it needs its own pin: both must honor an explicit format.
     */
    public void testExplicitFormatClaimsUnrecognizedExtensionUnderFirstFileWins() throws Exception {
        List<DatasetField> schema = List.of(attr("srcaddr", DataType.KEYWORD));
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/vpcflow/a.log.gz", schema);
        schemasByPath.put("s3://bucket/vpcflow/b.log.gz", schema);

        List<StorageEntry> listing = List.of(entry("s3://bucket/vpcflow/a.log.gz", 100), entry("s3://bucket/vpcflow/b.log.gz", 200));

        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        config.put("format", "parquet");

        ExternalSourceResolution resolution = resolveMultiFileWithConfig("s3://bucket/vpcflow/*", schemasByPath, listing, config);
        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, "s3://bucket/vpcflow/*");
        assertNotNull("explicit format must claim the FIRST_FILE_WINS anchor too", resolved);
        assertEquals(List.of("srcaddr"), resolved.metadata().schema().stream().map(DatasetField::name).toList());
    }

    /**
     * The claim must widen only for an <em>authoritative</em> format. {@code auto} is the "infer from the extension"
     * sentinel, so it must leave an unreadable extension unreadable — otherwise the config-aware selection would
     * claim everything and defer the failure to a much deeper, worse error inside the reader.
     */
    public void testFormatAutoDoesNotClaimUnrecognizedExtensionOnMultiFileGlob() {
        Map<String, List<DatasetField>> schemasByPath = Map.of("s3://bucket/vpcflow/a.log.gz", List.of(attr("a", DataType.KEYWORD)));
        List<StorageEntry> listing = List.of(entry("s3://bucket/vpcflow/a.log.gz", 100));

        Exception e = expectThrows(
            Exception.class,
            () -> resolveMultiFileWithConfig("s3://bucket/vpcflow/*", schemasByPath, listing, Map.of("format", "auto"))
        );

        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
        assertThat(e.getMessage(), containsString(FormatNameResolver.ambiguousDatasetFormatMessage()));
    }

    /**
     * An unregistered format name must not claim either — the widened selection keys on the format being registered,
     * not merely present.
     */
    public void testUnregisteredFormatDoesNotClaimUnrecognizedExtensionOnMultiFileGlob() {
        Map<String, List<DatasetField>> schemasByPath = Map.of("s3://bucket/vpcflow/a.log.gz", List.of(attr("a", DataType.KEYWORD)));
        List<StorageEntry> listing = List.of(entry("s3://bucket/vpcflow/a.log.gz", 100));

        Exception e = expectThrows(
            Exception.class,
            () -> resolveMultiFileWithConfig("s3://bucket/vpcflow/*", schemasByPath, listing, Map.of("format", "not-a-real-format"))
        );

        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
    }

    /**
     * The synchronous single-file path throws the same failure from the same builder, so it carries the same message
     * and the same status — the two throw sites must not drift back apart.
     */
    public void testSingleFileWithoutFormatReportsUnreadableExtension() {
        Map<String, List<DatasetField>> schemasByPath = Map.of("s3://bucket/vpcflow/a.log.gz", List.of(attr("a", DataType.KEYWORD)));

        Exception e = expectThrows(Exception.class, () -> resolveSingleFile("s3://bucket/vpcflow/a.log.gz", schemasByPath));

        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
        assertThat(e.getMessage(), containsString(FormatNameResolver.ambiguousDatasetFormatMessage()));
        assertThat(e.getMessage(), not(containsString("plugin is installed")));
    }

    /**
     * With no Iceberg catalog registered (flag off or not installed), a single extensionless S3 object path
     * with no {@code format} setting is not handed to a catalog: the resolver applies the standard file-format
     * check and fails with the dataset-format error, not an Iceberg metadata error.
     * <p>
     * This pins the contract established by the Iceberg feature flag: removing the catalog as a claimant
     * means extensionless paths fall through to file-format inference, which correctly rejects them as
     * ambiguous rather than forwarding them to a catalog that would fail with a 400 for an unrelated reason.
     */
    public void testExtensionlessS3ObjectWithoutCatalogFailsWithFormatError() {
        String path = "s3://bucket/data/my_table";
        Map<String, List<DatasetField>> schemasByPath = Map.of(path, List.of(attr("a", DataType.KEYWORD)));

        Exception e = expectThrows(Exception.class, () -> resolveSingleFile(path, schemasByPath));

        assertEquals("an extensionless path with no format is a client error", RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
        assertThat(
            "must fail with the dataset-format error, not an Iceberg metadata error",
            e.getMessage(),
            containsString(FormatNameResolver.ambiguousDatasetFormatMessage())
        );
    }

    /**
     * A single-segment extension reports itself alone — the two-segment tail is for compound names only, and must not
     * drag a preceding dotted stem into the message.
     */
    public void testUnreadableSingleSegmentExtensionIsReportedAlone() {
        Map<String, List<DatasetField>> schemasByPath = Map.of("s3://bucket/data/events.avro", List.of(attr("a", DataType.KEYWORD)));

        Exception e = expectThrows(Exception.class, () -> resolveSingleFile("s3://bucket/data/events.avro", schemasByPath));

        assertThat(e.getMessage(), containsString(FormatNameResolver.ambiguousDatasetFormatMessage()));
    }

    /**
     * A listed object whose inferred format exists and differs from the dataset format fails closed,
     * naming that object. Unrecognized names stay allowed under the declared format.
     */
    public void testListedRegisteredFormatConflictNamesTheParquetObject() {
        Map<String, List<DatasetField>> schemasByPath = Map.of(
            "s3://bucket/a.csv",
            List.of(attr("id", DataType.INTEGER)),
            "s3://bucket/b.parquet",
            List.of(attr("id", DataType.INTEGER))
        );
        List<StorageEntry> listing = List.of(entry("s3://bucket/a.csv", 10), entry("s3://bucket/b.parquet", 20));

        Exception e = expectThrows(
            Exception.class,
            () -> resolveMultiFileWithConfig("s3://bucket/*", schemasByPath, listing, Map.of("format", "csv"))
        );

        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
        assertThat(e.getMessage(), containsString(FormatNameResolver.listedFormatConflictMessage("b.parquet", "parquet", "csv")));
        assertThat(e.getMessage(), not(containsString("s3://bucket")));
    }

    /**
     * Mixed registered extensions in the resource pattern itself are refused before listing. Detection
     * never votes from listed files.
     */
    public void testMixedCommaListWithoutFormatFailsFromPattern() {
        Map<String, List<DatasetField>> schemasByPath = Map.of(
            "s3://bucket/a.parquet",
            List.of(attr("id", DataType.INTEGER)),
            "s3://bucket/b.csv",
            List.of(attr("id", DataType.INTEGER))
        );
        String resource = "s3://bucket/a.parquet,s3://bucket/b.csv";
        Exception e = expectThrows(Exception.class, () -> {
            ExternalSourceResolver resolver = createCsvAndParquetResolver(schemasByPath, Map.of());
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(resource), Map.of(), future);
            future.actionGet();
        });
        assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
        assertThat(e.getMessage(), containsString("implied formats"));
        assertThat(e.getMessage(), containsString("csv"));
        assertThat(e.getMessage(), containsString("parquet"));
    }

    // ===== Resolver + Cache integration =====

    /**
     * Cacheable multi-file resolves keep per-file row count and readable-unit count on
     * {@code FileSchemaInfo} for both the cold harvest and a warm schema-cache hit. Column
     * statistics stay off that map; {@link #testMultiFileSchemaMapKeepsFileLevelCountsOnly} locks
     * that. The relation fold and the schema cache still hold them.
     */
    public void testCacheableColdResolveCarriesHarvestedStatistics() throws Exception {
        List<DatasetField> schema = List.of(attr("id", DataType.LONG));
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/a.parquet", schema);
        schemasByPath.put("s3://bucket/data/b.parquet", schema);
        Map<String, Long> rowCountsByPath = Map.of("s3://bucket/data/a.parquet", 11L, "s3://bucket/data/b.parquet", 22L);

        List<StorageEntry> listing = List.of(entry("s3://bucket/data/a.parquet", 100), entry("s3://bucket/data/b.parquet", 200));
        CountingStorageProvider provider = new CountingStorageProvider(Map.of("s3://bucket/data/", listing), schemasByPath);

        Settings settings = Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();
        String glob = "s3://bucket/data/*.parquet";
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings)) {
            ExternalSourceResolver resolver = createResolverWithReader(
                provider,
                new StubFormatReaderWithStats(schemasByPath, rowCountsByPath),
                cacheService
            );
            for (FormatReader.SchemaResolution strategy : MULTI_FILE_STRATEGIES) {
                Map<String, Map<String, Object>> pathConfigs = Map.of(glob, new HashMap<>(configFor(strategy)));
                PlainActionFuture<ExternalSourceResolution> f1 = new PlainActionFuture<>();
                resolvePaths(resolver, List.of(glob), pathConfigs, f1);
                ExternalSourceResolution.ResolvedSource cold = soleResolvedSource(f1.actionGet(), glob);
                assertEquals("[" + strategy + "]", 2, cold.schemaMap().size());
                for (Map.Entry<StoragePath, SchemaReconciliation.FileSchemaInfo> e : cold.schemaMap().entrySet()) {
                    SourceStatistics stats = e.getValue().statistics();
                    assertNotNull("[" + strategy + "] cold resolve must carry harvested statistics for " + e.getKey(), stats);
                    assertEquals(rowCountsByPath.get(e.getKey().toString()).longValue(), stats.rowCount().getAsLong());
                    assertEquals(1L, stats.readableUnitCount().orElse(-1));
                }

                PlainActionFuture<ExternalSourceResolution> f2 = new PlainActionFuture<>();
                resolvePaths(resolver, List.of(glob), pathConfigs, f2);
                ExternalSourceResolution.ResolvedSource warm = soleResolvedSource(f2.actionGet(), glob);
                assertEquals("[" + strategy + "]", 2, warm.schemaMap().size());
                for (Map.Entry<StoragePath, SchemaReconciliation.FileSchemaInfo> e : warm.schemaMap().entrySet()) {
                    SourceStatistics stats = e.getValue().statistics();
                    assertNotNull("[" + strategy + "] warm serve must reconstruct typed statistics for " + e.getKey(), stats);
                    assertEquals(rowCountsByPath.get(e.getKey().toString()).longValue(), stats.rowCount().getAsLong());
                    assertEquals(1L, stats.readableUnitCount().orElse(-1));
                }
            }
        }
    }

    /**
     * Multi-file schema maps keep file-level counts only. Column min/max stay on the relation fold and in the
     * schema cache; copying them onto every file is the working set this resolve is not allowed to hold.
     * A one-file listing still carries the anchor harvest, including its column statistics.
     */
    public void testMultiFileSchemaMapKeepsFileLevelCountsOnly() throws Exception {
        String a = "s3://bucket/data/a.parquet";
        String b = "s3://bucket/data/b.parquet";
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        schemas.put(a, schema);
        schemas.put(b, schema);
        Map<String, Long> rowCounts = Map.of(a, 10L, b, 20L);
        List<StorageEntry> listing = List.of(entry(a, 100), entry(b, 200));
        StubFormatReaderWithStats reader = new StubFormatReaderWithStats(schemas, rowCounts) {
            @Override
            Optional<Map<String, SourceStatistics.ColumnStatistics>> columnsFor(String path) {
                return Optional.of(Map.of("x", longColumn(1L, 9L)));
            }
        };
        CountingStorageProvider provider = new CountingStorageProvider(Map.of(PREFIX, listing), schemas);
        ExternalSourceResolver resolver = createResolverWithReader(provider, reader, null);

        for (FormatReader.SchemaResolution strategy : MULTI_FILE_STRATEGIES) {
            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(
                resolveFfwWithConfig(resolver, Set.of(GLOB), configFor(strategy)),
                GLOB
            );
            assertNotNull(resolved);
            assertEquals(1L, resolved.metadata().sourceMetadata().get(SourceStatisticsSerializer.columnMinKey("x")));
            assertEquals(2, resolved.schemaMap().size());
            for (SchemaReconciliation.FileSchemaInfo info : resolved.schemaMap().values()) {
                SourceStatistics stats = info.statistics();
                assertNotNull(stats);
                assertTrue(stats.rowCount().isPresent());
                assertEquals(1L, stats.readableUnitCount().orElse(-1));
                assertTrue(strategy + " schema map must not keep column statistics", stats.columnStatistics().isEmpty());
            }
        }

        Map<String, List<DatasetField>> oneSchema = Map.of(a, schema);
        StubFormatReaderWithStats oneReader = new StubFormatReaderWithStats(oneSchema, Map.of(a, 10L)) {
            @Override
            Optional<Map<String, SourceStatistics.ColumnStatistics>> columnsFor(String path) {
                return Optional.of(Map.of("x", longColumn(1L, 9L)));
            }
        };
        ExternalSourceResolver oneResolver = createResolverWithReader(
            new CountingStorageProvider(Map.of(PREFIX, List.of(entry(a, 100))), oneSchema),
            oneReader,
            null
        );
        ExternalSourceResolution.ResolvedSource one = soleResolvedSource(
            resolveFfwWithConfig(oneResolver, Set.of(GLOB), configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS)),
            GLOB
        );
        SourceStatistics anchorStats = one.schemaMap().get(StoragePath.of(a)).statistics();
        assertNotNull(anchorStats);
        assertTrue("a one-file listing keeps the anchor column harvest", anchorStats.columnStatistics().isPresent());
    }

    /**
     * A multi-file fan-out whose harvests cannot fit the schema budget must not retain one entry per file,
     * and must not evict a dataset that was already cached.
     */
    public void testOversizedMultiFileListingDoesNotFillSchemaCache() throws Exception {
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));
        long entryBytes = SchemaCacheEntry.from(new SimpleSourceMetadata(schema, "parquet", "s3://bucket/data/a.parquet")).estimatedBytes();
        // A total whose SCHEMA slice holds exactly two of these entries. The schema store takes a fifth of the
        // total, so 10 entry-widths give a 2-entry schema slice. The premise is asserted below rather than
        // trusted, so a reshare of the slices fails here with a figure instead of as an eviction.
        Settings settings = Settings.builder()
            .put("esql.external.cache.size", (entryBytes * 10) + "b")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.UNION_BY_NAME));
        int files = 6;
        List<StorageEntry> listing = new ArrayList<>();
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        for (int i = 0; i < files; i++) {
            String path = String.format(Locale.ROOT, "s3://bucket/data/part-%02d.parquet", i);
            listing.add(entry(path, 100));
            schemas.put(path, schema);
        }
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings)) {
            SchemaCacheKey sentinelKey = SchemaCacheKey.build(
                "s3://other/keep.parquet",
                0L,
                TestDatasetIdentities.identity("parquet", "", config),
                false
            );
            SchemaCacheEntry sentinel = SchemaCacheEntry.from(new SimpleSourceMetadata(schema, "parquet", "s3://other/keep.parquet"));
            assertThat(
                "fixture premise: the schema slice must hold about two of these entries",
                (Long) cacheService.usageStats().get("schema_budget_bytes"),
                allOf(greaterThanOrEqualTo(entryBytes * 2), lessThan(entryBytes * 3))
            );
            cacheService.putSchema(sentinelKey, sentinel);
            ExternalSourceResolver resolver = createResolver(
                schemas,
                Map.of(PREFIX, listing),
                Settings.EMPTY,
                null,
                null,
                null,
                cacheService
            );
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(GLOB), Map.of(GLOB, config), future);
            assertNotNull(soleResolvedSource(future.actionGet(), GLOB));
            assertNotNull(
                "a listing that does not fit must not evict an unrelated schema entry",
                cacheService.getSchemaIfPresent(sentinelKey)
            );
            for (int i = 0; i < files; i++) {
                String path = String.format(Locale.ROOT, "s3://bucket/data/part-%02d.parquet", i);
                SchemaCacheKey key = SchemaCacheKey.build(path, 0L, TestDatasetIdentities.identity("parquet", "", config), false);
                assertNull("oversized fan-out must not retain " + path, cacheService.getSchemaIfPresent(key));
            }
            assertEquals(1, cacheService.usageStats().get("schema_cache.count"));
        }
    }

    /**
     * Pinned ceiling for {@link #testWideSchemaFanOutAdmissionAtScale}. Today a LONG column weighs ~586 B: 5 harvested stat
     * entries x ~100 B ({@code HeapEstimates} map entry), ~80 B of {@code DatasetField} (shell + name), a 4 B list slot and
     * ~2 B of amortized entry overhead. Without compressed oops the shell and slot grow by ~20 B, so 640 holds on every
     * JVM layout while one more ~100 B stat entry per column trips it.
     */
    private static final long WIDE_ENTRY_BYTES_PER_COLUMN = 640;

    /**
     * A wide schema (200 columns, each with a full Parquet-shaped harvest) over 1000 files: the scale at which per-column
     * metadata decides whether a fan-out is cached at all. The per-column ceiling is pinned rather than derived, so heavier
     * weighing or serialization of the harvested stats fails here instead of silently tipping real listings over the
     * schema budget. The admission boundary is derived from the measured weight and checked against the reported budget.
     */
    public void testWideSchemaFanOutAdmissionAtScale() throws Exception {
        int columns = 200;
        int files = 1000;
        WideFanOut probe = wideFanOut(columns, files, 1L << 30, true);
        assertEquals("the probe must retain every file's entry", files, probe.count());
        assertEquals("every entry must weigh the same as the anchor that sizes admission", 0L, probe.weightBytes() % files);
        assertEquals("a warm re-resolve must read no file", 0L, probe.warmReads());
        assertWideGathers(probe, files, 0, 2);
        long entryBytes = probe.weightBytes() / files;
        long bareBytes = SchemaCacheEntry.from(new SimpleSourceMetadata(wideSchema(columns), "parquet", PREFIX + "part-0000.parquet"))
            .estimatedBytes();
        assertThat(
            "the harvest must reach the entry: at least one stat per column weighed",
            entryBytes - bareBytes,
            greaterThan(columns * 100L)
        );
        assertThat(
            "per-column schema-cache weight grew; raise this ceiling only deliberately",
            entryBytes / columns,
            lessThanOrEqualTo(WIDE_ENTRY_BYTES_PER_COLUMN)
        );

        // The schema slice is a fifth of esql.external.cache.size; the budget assertions keep that share honest.
        WideFanOut refused = wideFanOut(columns, files, (files * entryBytes - 1) * 5, true);
        assertEquals(files * entryBytes - 1, refused.budgetBytes());
        assertEquals("one byte under the boundary the fan-out is refused", 1L, refused.refused());
        assertEquals(0L, refused.count());
        // union_by_name needs every file, so a refused gather never stops early: the warm pass, refused again, reads them all.
        assertEquals("a refused fan-out leaves nothing for a warm re-resolve", files, refused.warmReads());
        assertWideGathers(refused, files, 2, 2);
        WideFanOut admitted = wideFanOut(columns, files, files * entryBytes * 5, false);
        assertEquals(files * entryBytes, admitted.budgetBytes());
        assertEquals("exactly at the boundary the fan-out is admitted", 0L, admitted.refused());
        assertEquals(files, admitted.count());
        assertWideGathers(admitted, files, 0, 1);
    }

    /** Every gather resolves every file, from storage or the schema cache, and each refusal reaches the node registry. */
    private static void assertWideGathers(WideFanOut fanOut, int files, long refusals, int gathers) {
        assertEquals("refusals on the node registry", refusals, fanOut.meteredRefusals());
        assertEquals("files resolved per gather", Collections.nCopies(gathers, (long) files), fanOut.meteredFilesResolved());
    }

    private static List<DatasetField> wideSchema(int columns) {
        return IntStream.range(0, columns).mapToObj(c -> attr(String.format(Locale.ROOT, "c%03d", c), DataType.LONG)).toList();
    }

    /**
     * {@link #wideFanOut} outcome; cache figures are taken after the cold pass, {@code warmReads} is -1 when not run. The
     * node metrics ({@code meteredRefusals}, {@code meteredFilesResolved}: one sample per gather) span both passes.
     */
    private record WideFanOut(
        long warmReads,
        long count,
        long weightBytes,
        long refused,
        long budgetBytes,
        long meteredRefusals,
        List<Long> meteredFilesResolved
    ) {}

    /**
     * Cold (and optionally warm) union_by_name resolve of {@code files} zero-padded, equal-sized Parquet-stub files
     * sharing one {@code columns}-wide schema, every column carrying the same full harvest.
     */
    private WideFanOut wideFanOut(int columns, int files, long cacheBytes, boolean warm) throws Exception {
        List<DatasetField> schema = wideSchema(columns);
        SourceStatistics.ColumnStatistics column = new SourceStatistics.ColumnStatistics() {
            @Override
            public OptionalLong nullCount() {
                return OptionalLong.of(0);
            }

            @Override
            public OptionalLong valueCount() {
                return OptionalLong.of(100);
            }

            @Override
            public OptionalLong distinctCount() {
                return OptionalLong.of(10);
            }

            @Override
            public Optional<Object> minValue() {
                return Optional.of(1L);
            }

            @Override
            public Optional<Object> maxValue() {
                return Optional.of(9L);
            }

            @Override
            public OptionalLong sizeInBytes() {
                return OptionalLong.of(800);
            }
        };
        Map<String, SourceStatistics.ColumnStatistics> harvest = new HashMap<>();
        schema.forEach(field -> harvest.put(field.name(), column));
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        Map<String, Long> rowCounts = new HashMap<>();
        List<StorageEntry> listing = new ArrayList<>();
        for (int f = 0; f < files; f++) {
            String path = String.format(Locale.ROOT, "%spart-%04d.parquet", PREFIX, f);
            schemas.put(path, schema);
            rowCounts.put(path, 100L);
            listing.add(entry(path, 100));
        }
        AtomicInteger reads = new AtomicInteger();
        StubFormatReaderWithStats reader = new StubFormatReaderWithStats(schemas, rowCounts, reads) {
            @Override
            Optional<Map<String, SourceStatistics.ColumnStatistics>> columnsFor(String path) {
                return Optional.of(harvest);
            }
        };
        Settings settings = Settings.builder()
            .put("esql.external.cache.size", cacheBytes + "b")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();
        RecordingMeterRegistry meterRegistry = new RecordingMeterRegistry();
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings)) {
            ExternalSourceResolver resolver = createResolverWithReader(
                new StubStorageProvider(Map.of(PREFIX, listing), schemas),
                reader,
                cacheService,
                Settings.EMPTY,
                meterRegistry
            );
            Map<String, Object> config = configFor(FormatReader.SchemaResolution.UNION_BY_NAME);
            assertWideRowCount(resolveWide(resolver, config), files);
            Map<String, Object> stats = cacheService.usageStats();
            long warmReads = -1;
            if (warm) {
                reads.set(0);
                ExternalSourceResolution.ResolvedSource warmSource = resolveWide(resolver, config);
                assertWideRowCount(warmSource, files);
                Map<String, Object> warmStats = warmSource.metadata().sourceMetadata();
                for (DatasetField field : schema) {
                    String name = field.name();
                    assertEquals(name + " warm minimum", 1L, warmStats.get(SourceStatisticsSerializer.columnMinKey(name)));
                    assertEquals(name + " warm maximum", 9L, warmStats.get(SourceStatisticsSerializer.columnMaxKey(name)));
                }
                warmReads = reads.get();
            }
            return new WideFanOut(
                warmReads,
                ((Number) stats.get("schema_cache.count")).longValue(),
                ((Number) stats.get("schema_cache.weight_bytes")).longValue(),
                ((Number) stats.get("schema_fan_out.refused")).longValue(),
                ((Number) stats.get("schema_budget_bytes")).longValue(),
                ndFanOutRefusals(meterRegistry),
                ndFilesResolved(meterRegistry).stream().map(Measurement::getLong).toList()
            );
        }
    }

    /** {@code COUNT(*)} folds from the per-file row counts (100 each), whether or not the fan-out was admitted. */
    private static void assertWideRowCount(ExternalSourceResolution.ResolvedSource source, int files) {
        assertEquals(100L * files, source.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_ROW_COUNT));
    }

    private ExternalSourceResolution.ResolvedSource resolveWide(ExternalSourceResolver resolver, Map<String, Object> config)
        throws Exception {
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(GLOB), Map.of(GLOB, new HashMap<>(config)), future);
        ExternalSourceResolution.ResolvedSource source = soleResolvedSource(future.actionGet(), GLOB);
        assertNotNull(source);
        return source;
    }

    private static SourceStatistics.ColumnStatistics longColumn(long min, long max) {
        return new SourceStatistics.ColumnStatistics() {
            @Override
            public OptionalLong nullCount() {
                return OptionalLong.empty();
            }

            @Override
            public OptionalLong distinctCount() {
                return OptionalLong.empty();
            }

            @Override
            public Optional<Object> minValue() {
                return Optional.of(min);
            }

            @Override
            public Optional<Object> maxValue() {
                return Optional.of(max);
            }
        };
    }

    public void testCacheableColdSingleFileResolveCarriesHarvestedStatistics() throws Exception {
        String path = "s3://bucket/data/single.parquet";
        StoragePath storagePath = StoragePath.of(path);
        List<DatasetField> schema = List.of(attr("id", DataType.LONG));
        Map<String, List<DatasetField>> schemasByPath = Map.of(path, schema);
        CountingStorageProvider provider = new CountingStorageProvider(Map.of(), schemasByPath);
        Settings settings = Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings)) {
            ExternalSourceResolver resolver = createResolverWithReader(
                provider,
                new StubFormatReaderWithStats(schemasByPath, Map.of(path, 11L)),
                cacheService
            );

            PlainActionFuture<ExternalSourceResolution> f1 = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(path), Map.of(), f1);
            SourceStatistics coldStatistics = soleResolvedSource(f1.actionGet(), path).schemaMap().get(storagePath).statistics();
            assertNotNull(coldStatistics);
            assertEquals(11L, coldStatistics.rowCount().getAsLong());
            assertEquals(1L, coldStatistics.readableUnitCount().orElse(-1));

            PlainActionFuture<ExternalSourceResolution> f2 = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(path), Map.of(), f2);
            SourceStatistics warmStatistics = soleResolvedSource(f2.actionGet(), path).schemaMap().get(storagePath).statistics();
            assertNotNull(warmStatistics);
            assertEquals(11L, warmStatistics.rowCount().getAsLong());
            assertEquals(1L, warmStatistics.readableUnitCount().orElse(-1));
        }
    }

    /**
     * A filtered query must not poison the listing cache for a later unfiltered one. The filter's hints narrow the
     * listing to a subset of the files; keyed only on the path, that subset would be served back to a query that
     * carries no filter, which then silently sees fewer files than the dataset holds. Here the {@code _file.name}
     * hint on a plain glob prunes the listing to one file; the unfiltered follow-up must still see all three.
     * Loops {@link #MULTI_FILE_STRATEGIES}: file-count is the assertion the IT cannot make, and default
     * UNION_BY_NAME is the product rail.
     */
    public void testAHintNarrowsTheListingWithoutPoisoningTheUnfilteredCache() throws Exception {
        String glob = "s3://bucket/data/*.parquet";
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));
        schemas.put("s3://bucket/data/a.parquet", schema);
        schemas.put("s3://bucket/data/b.parquet", schema);
        schemas.put("s3://bucket/data/c.parquet", schema);
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/a.parquet", 100),
            entry("s3://bucket/data/b.parquet", 200),
            entry("s3://bucket/data/c.parquet", 300)
        );
        var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
            FileMetadataColumns.NAME,
            PartitionFilterHintExtractor.Operator.EQUALS,
            List.of("a.parquet")
        );

        for (FormatReader.SchemaResolution strategy : MULTI_FILE_STRATEGIES) {
            CountingStorageProvider provider = new CountingStorageProvider(Map.of("s3://bucket/data/", listing), schemas);
            try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
                ExternalSourceResolver resolver = createResolverWithCache(provider, schemas, cacheService);

                // Hints narrow the listing in every inferred mode: the files the query reads are what
                // discovery charges. Cache keys still include the hints, so the unfiltered follow-up
                // is not served the filtered subset.
                ExternalSourceResolution filtered = resolveWith(resolver, glob, Map.of(glob, List.of(hint)), strategy);
                assertEquals(
                    "[" + strategy + "] a file-name hint keeps only the matching file",
                    1,
                    soleResolvedSource(filtered, glob).fileList().fileCount()
                );

                ExternalSourceResolution unfiltered = resolveWith(resolver, glob, Map.of(), strategy);
                assertEquals(
                    "[" + strategy + "] the unfiltered query must see every file, not the filtered query's cached subset",
                    3,
                    soleResolvedSource(unfiltered, glob).fileList().fileCount()
                );
            }
        }
    }

    /**
     * The keyed-glob form of the same defect: {@code WHERE year == 2024} rewrites the glob to a single partition
     * folder, so the cached listing enumerates only that folder. An unfiltered follow-up must not be served that
     * narrowed listing.
     */
    public void testAPartitionHintPrunesTheListingWithoutPoisoningTheUnfilteredCache() throws Exception {
        String glob = "s3://bucket/data/year=*/*.parquet";
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        schemas.put("s3://bucket/data/year=2024/a.parquet", schema);
        schemas.put("s3://bucket/data/year=2025/b.parquet", schema);
        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
        listingsByPrefix.put(
            "s3://bucket/data/",
            List.of(entry("s3://bucket/data/year=2024/a.parquet", 100), entry("s3://bucket/data/year=2025/b.parquet", 200))
        );
        listingsByPrefix.put("s3://bucket/data/year=2024/", List.of(entry("s3://bucket/data/year=2024/a.parquet", 100)));
        var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
            "year",
            PartitionFilterHintExtractor.Operator.EQUALS,
            List.of(2024)
        );

        for (FormatReader.SchemaResolution strategy : MULTI_FILE_STRATEGIES) {
            CountingStorageProvider provider = new CountingStorageProvider(listingsByPrefix, schemas);
            try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
                ExternalSourceResolver resolver = createResolverWithCache(provider, schemas, cacheService);

                ExternalSourceResolution filtered = resolveWith(resolver, glob, Map.of(glob, List.of(hint)), strategy);
                assertEquals(
                    "[" + strategy + "] a partition hint keeps only the matching folder",
                    1,
                    soleResolvedSource(filtered, glob).fileList().fileCount()
                );

                ExternalSourceResolution unfiltered = resolveWith(resolver, glob, Map.of(), strategy);
                assertEquals(
                    "[" + strategy + "] the unfiltered query must enumerate every partition, not the filtered query's single folder",
                    2,
                    soleResolvedSource(unfiltered, glob).fileList().fileCount()
                );
            }
        }
    }

    /**
     * A filter that rewrites the glob to a folder that does not exist must resolve to one inference-anchor
     * file, not raise "Glob pattern matched no files". Three files at cap 2 must not throw. The leftover
     * file is not the dataset, so stats are partial under both FFW and UBN.
     */
    public void testZeroMatchPartitionFilterResolvesToOneInferenceAnchorNotError() throws Exception {
        String glob = "s3://bucket/data/year=*/*.parquet";
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        schemas.put("s3://bucket/data/year=2024/a.parquet", schema);
        schemas.put("s3://bucket/data/year=2024/b.parquet", schema);
        schemas.put("s3://bucket/data/year=2025/c.parquet", schema);
        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
        listingsByPrefix.put(
            "s3://bucket/data/",
            List.of(
                entry("s3://bucket/data/year=2024/a.parquet", 100),
                entry("s3://bucket/data/year=2024/b.parquet", 100),
                entry("s3://bucket/data/year=2025/c.parquet", 100)
            )
        );
        // The narrowed prefix s3://bucket/data/year=2099/ is deliberately absent: an object store lists it as empty.

        var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
            "year",
            PartitionFilterHintExtractor.Operator.EQUALS,
            List.of(2099)
        );
        Settings cap = Settings.builder().put(ExternalSourceSettings.MAX_DISCOVERED_FILES.getKey(), 2).build();

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            for (FormatReader.SchemaResolution strategy : List.of(
                FormatReader.SchemaResolution.UNION_BY_NAME,
                FormatReader.SchemaResolution.FIRST_FILE_WINS
            )) {
                ExternalSourceResolver resolver = createResolver(schemas, listingsByPrefix, cap, null, null, null, cacheService);
                ExternalSourceResolution resolution = resolveWith(resolver, glob, Map.of(glob, List.of(hint)), strategy);
                ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, glob);
                assertEquals(1, resolved.fileList().fileCount());
                assertTrue(resolved.fileList().isInferenceAnchor());
                assertEquals(
                    "[" + strategy + "] inference-anchor footer is not the dataset",
                    Boolean.TRUE,
                    resolved.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL)
                );
            }
        }
    }

    /** Hinted all-pruned listing must not serve an unhinted query; the loader runs again for the full glob. */
    public void testAllPrunedThenUnfilteredListsEveryFile() throws Exception {
        String glob = "s3://bucket/data/year=*/*.parquet";
        List<DatasetField> schema = List.of(attr("x", DataType.INTEGER));
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        schemas.put("s3://bucket/data/year=2024/a.parquet", schema);
        schemas.put("s3://bucket/data/year=2025/b.parquet", schema);
        schemas.put("s3://bucket/data/year=2026/c.parquet", schema);
        List<StorageEntry> files = List.of(
            entry("s3://bucket/data/year=2024/a.parquet", 100),
            entry("s3://bucket/data/year=2025/b.parquet", 100),
            entry("s3://bucket/data/year=2026/c.parquet", 100)
        );
        CountingStorageProvider provider = new CountingStorageProvider(Map.of("s3://bucket/data/", files), schemas);
        var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
            "year",
            PartitionFilterHintExtractor.Operator.EQUALS,
            List.of(2099)
        );

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver resolver = createResolverWithCache(provider, schemas, cacheService);
            ExternalSourceResolution hinted = resolveWith(
                resolver,
                glob,
                Map.of(glob, List.of(hint)),
                FormatReader.SchemaResolution.UNION_BY_NAME
            );
            assertEquals(1, soleResolvedSource(hinted, glob).fileList().fileCount());
            assertTrue(soleResolvedSource(hinted, glob).fileList().isInferenceAnchor());
            int afterHinted = provider.listCallCount.get();

            ExternalSourceResolution unhinted = resolveWith(resolver, glob, Map.of(), FormatReader.SchemaResolution.UNION_BY_NAME);
            assertEquals(3, soleResolvedSource(unhinted, glob).fileList().fileCount());
            assertFalse(soleResolvedSource(unhinted, glob).fileList().isInferenceAnchor());
            assertTrue("unhinted query must list again, not reuse the hinted one-file entry", provider.listCallCount.get() > afterHinted);
        }
    }

    /**
     * All-pruned UBN infers columns from the leftover file, not the union across the glob. Rows are empty
     * either way; LIMIT 0 / columns() report the leftover schema.
     */
    public void testUnionByNameAllPrunedSchemaIsLeftoverFile() throws Exception {
        String glob = "s3://bucket/data/year=*/*.parquet";
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        schemas.put("s3://bucket/data/year=2024/a.parquet", List.of(attr("x", DataType.INTEGER)));
        schemas.put("s3://bucket/data/year=2025/b.parquet", List.of(attr("x", DataType.INTEGER), attr("y", DataType.KEYWORD)));
        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
        listingsByPrefix.put(
            "s3://bucket/data/",
            List.of(entry("s3://bucket/data/year=2024/a.parquet", 100), entry("s3://bucket/data/year=2025/b.parquet", 100))
        );
        var hint = new PartitionFilterHintExtractor.PartitionFilterHint(
            "year",
            PartitionFilterHintExtractor.Operator.EQUALS,
            List.of(2099)
        );
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver resolver = createResolver(schemas, listingsByPrefix, Settings.EMPTY, null, null, null, cacheService);
            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(
                resolveWith(resolver, glob, Map.of(glob, List.of(hint)), FormatReader.SchemaResolution.UNION_BY_NAME),
                glob
            );
            assertTrue(resolved.fileList().isInferenceAnchor());
            List<String> names = resolved.metadata().schema().stream().map(DatasetField::name).toList();
            assertFalse("leftover year=2024 file has no y; UBN must not union the pruned year", names.contains("y"));
            assertTrue(names.contains("x"));
        }
    }

    private ExternalSourceResolution resolveWith(
        ExternalSourceResolver resolver,
        String glob,
        Map<String, List<PartitionFilterHintExtractor.PartitionFilterHint>> filterHints,
        FormatReader.SchemaResolution strategy
    ) {
        Map<String, Map<String, Object>> pathConfigs = Map.of(glob, new HashMap<>(configFor(strategy)));
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(glob), pathConfigs, filterHints, null, null, future);
        return future.actionGet();
    }

    /**
     * Every inferred schema-resolution mode must consult the listing cache and the schema cache.
     * A second resolve of the same glob must add zero listing-loader calls and zero schema-loader
     * calls. Parameterized over {@link #MULTI_FILE_STRATEGIES} so any new mode inherits the invariant.
     * UNION_BY_NAME used to skip {@code cachedListing} (raw {@code GlobExpander.expand}).
     */
    public void testMultiFileCacheReducesListingAndSchemaLoaderCallsPerStrategy() throws Exception {
        Settings cacheSettings = Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();

        for (FormatReader.SchemaResolution strategy : MULTI_FILE_STRATEGIES) {
            List<DatasetField> schema = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
            Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
            schemasByPath.put("s3://bucket/data/a.parquet", schema);
            schemasByPath.put("s3://bucket/data/b.parquet", schema);
            schemasByPath.put("s3://bucket/data/c.parquet", schema);

            List<StorageEntry> listing = List.of(
                entry("s3://bucket/data/a.parquet", 100),
                entry("s3://bucket/data/b.parquet", 200),
                entry("s3://bucket/data/c.parquet", 300)
            );

            CountingStorageProvider countingProvider = new CountingStorageProvider(Map.of("s3://bucket/data/", listing), schemasByPath);

            Map<String, Map<String, Object>> pathConfigs = Map.of("s3://bucket/data/*.parquet", new HashMap<>(configFor(strategy)));

            try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheSettings)) {
                ExternalSourceResolver resolver = createResolverWithCache(countingProvider, schemasByPath, cacheService);

                PlainActionFuture<ExternalSourceResolution> f1 = new PlainActionFuture<>();
                resolvePaths(resolver, List.of("s3://bucket/data/*.parquet"), pathConfigs, f1);
                ExternalSourceResolution res1 = f1.actionGet();
                assertNotNull(
                    "[" + strategy + "] first resolve must produce a source",
                    soleResolvedSource(res1, "s3://bucket/data/*.parquet")
                );
                int listCallsAfterFirst = countingProvider.listCallCount.get();
                int schemaCallsAfterFirst = countingProvider.schemaCallCount.get();
                assertTrue("[" + strategy + "] listing loader must be invoked on first resolve", listCallsAfterFirst > 0);
                assertTrue("[" + strategy + "] schema loader must be invoked on first resolve", schemaCallsAfterFirst > 0);

                PlainActionFuture<ExternalSourceResolution> f2 = new PlainActionFuture<>();
                resolvePaths(resolver, List.of("s3://bucket/data/*.parquet"), pathConfigs, f2);
                ExternalSourceResolution res2 = f2.actionGet();
                assertNotNull(
                    "[" + strategy + "] second resolve must produce a source",
                    soleResolvedSource(res2, "s3://bucket/data/*.parquet")
                );

                assertEquals(
                    "[" + strategy + "] listing loader must not be called again on second resolve (cache hit invariant)",
                    listCallsAfterFirst,
                    countingProvider.listCallCount.get()
                );
                assertEquals(
                    "[" + strategy + "] schema loader must not be called again on second resolve (cache hit invariant)",
                    schemaCallsAfterFirst,
                    countingProvider.schemaCallCount.get()
                );
            }
        }
    }

    /**
     * One resolve call, one glob, two configurations: two resolutions come back, each retrievable under its own read,
     * and the store was listed once per spec.
     * <p>
     * This is the resolver's half of the defect. Both specs are in the one call the session makes, and keyed by the
     * resource alone the second would overwrite the first in the accumulation map — one entry back, one listing, and
     * whichever relation lost the race listed and inferred under the other's settings. The two configurations here are
     * the pair the suite already knows produce different listings (first-file-wins sorts by {@code list}, union-by-name
     * by {@code name}), so a shared entry would also be the wrong file order.
     */
    public void testOneGlobReadTwoWaysResolvesTwice() throws Exception {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/a.parquet", schema);
        schemasByPath.put("s3://bucket/data/b.parquet", schema);
        List<StorageEntry> listing = List.of(entry("s3://bucket/data/a.parquet", 100), entry("s3://bucket/data/b.parquet", 200));
        CountingStorageProvider countingProvider = new CountingStorageProvider(Map.of("s3://bucket/data/", listing), schemasByPath);
        String glob = "s3://bucket/data/*.parquet";
        ExternalSourceSpec asFirstFileWins = new ExternalSourceSpec(glob, configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        ExternalSourceSpec asUnionByName = new ExternalSourceSpec(glob, configFor(FormatReader.SchemaResolution.UNION_BY_NAME));

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver resolver = createResolverWithCache(countingProvider, schemasByPath, cacheService);

            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolver.resolve(List.of(asFirstFileWins, asUnionByName), null, null, null, null, null, false, future);
            ExternalSourceResolution resolution = future.actionGet();

            assertThat(
                "one glob read two ways is two resolutions",
                resolution.resolved().keySet(),
                equalTo(Set.of(asFirstFileWins, asUnionByName))
            );
            assertNotNull("the first-file-wins read must be retrievable", resolution.resolvedSource(asFirstFileWins));
            assertNotNull("the union-by-name read must be retrievable", resolution.resolvedSource(asUnionByName));
            assertEquals(2, resolution.resolvedSource(asFirstFileWins).fileList().fileCount());
            assertEquals(2, resolution.resolvedSource(asUnionByName).fileList().fileCount());
            assertEquals("each read lists for itself; the two orders share no cache entry", 2, countingProvider.listCallCount.get());
            // And the path alone no longer identifies a resolution, which is why the lookup takes a read.
            expectThrows(IllegalStateException.class, () -> soleResolvedSource(resolution, glob));
        }
    }

    /**
     * Default first-file-wins is {@code list}+{@code asc}; union-by-name is {@code name}+{@code asc}.
     * Those are different listings, so they must not share a cache entry. Pinning {@code file_sort_by: name}
     * on FFW recovers the shared entry — same order as UBN.
     */
    public void testListingCacheSharedAcrossSchemaResolutionStrategies() throws Exception {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/a.parquet", schema);
        schemasByPath.put("s3://bucket/data/b.parquet", schema);
        List<StorageEntry> listing = List.of(entry("s3://bucket/data/a.parquet", 100), entry("s3://bucket/data/b.parquet", 200));
        CountingStorageProvider countingProvider = new CountingStorageProvider(Map.of("s3://bucket/data/", listing), schemasByPath);
        String glob = "s3://bucket/data/*.parquet";

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver resolver = createResolverWithCache(countingProvider, schemasByPath, cacheService);

            PlainActionFuture<ExternalSourceResolution> ffw = new PlainActionFuture<>();
            resolvePaths(
                resolver,
                List.of(glob),
                Map.of(glob, new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS))),
                ffw
            );
            assertEquals(2, soleResolvedSource(ffw.actionGet(), glob).fileList().fileCount());
            int listCallsAfterFfw = countingProvider.listCallCount.get();
            assertTrue("FIRST_FILE_WINS must list at least once", listCallsAfterFfw > 0);

            PlainActionFuture<ExternalSourceResolution> ubn = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>(configFor(FormatReader.SchemaResolution.UNION_BY_NAME))), ubn);
            assertEquals(2, soleResolvedSource(ubn.actionGet(), glob).fileList().fileCount());
            assertTrue(
                "default FFW (list) and UBN (name) must not share a listing-cache entry",
                countingProvider.listCallCount.get() > listCallsAfterFfw
            );
            int listCallsAfterUbn = countingProvider.listCallCount.get();

            Map<String, Object> ffwByName = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
            ffwByName.put("file_sort_by", "name");
            PlainActionFuture<ExternalSourceResolution> named = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(glob), Map.of(glob, ffwByName), named);
            assertEquals(2, soleResolvedSource(named.actionGet(), glob).fileList().fileCount());
            assertEquals(
                "FFW file_sort_by=name is the same listing order as UBN, so it reuses that cache entry",
                listCallsAfterUbn,
                countingProvider.listCallCount.get()
            );
        }
    }

    private record ChangedDuringResolution(ExternalSourceResolution resolution, Exception failure, int listings) {}

    /**
     * Resolves the two-file union-by-name glob through a reader that finds the object gone since its listing was cached
     * for as long as {@code missingWhileListings} holds for the number of listings so far.
     */
    private ChangedDuringResolution resolveWithMissingReads(IntPredicate missingWhileListings) throws Exception {
        return resolveWithStaleReads(
            missingWhileListings,
            null,
            object -> new ExternalClientException(ExternalException.Condition.OBJECT_NOT_FOUND, object.path(), "", "")
        );
    }

    /**
     * Resolves the two-file union-by-name glob through a reader that finds the object rewritten since its listing was cached
     * for as long as {@code changedWhileListings} holds for the number of listings so far. Returns the outcome and how many
     * times the store was listed.
     */
    private ChangedDuringResolution resolveWithChangedReads(IntPredicate changedWhileListings, RuntimeException otherFailure)
        throws Exception {
        return resolveWithStaleReads(changedWhileListings, otherFailure, object -> new ExternalObjectChangedException(object.path()));
    }

    private ChangedDuringResolution resolveWithStaleReads(
        IntPredicate staleWhileListings,
        RuntimeException otherFailure,
        Function<StorageObject, RuntimeException> stale
    ) throws Exception {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/a.parquet", schema);
        schemasByPath.put("s3://bucket/data/b.parquet", schema);
        List<StorageEntry> listing = List.of(entry("s3://bucket/data/a.parquet", 100), entry("s3://bucket/data/b.parquet", 200));
        CountingStorageProvider provider = new CountingStorageProvider(Map.of("s3://bucket/data/", listing), schemasByPath);
        FormatReader reader = new StubFormatReader(schemasByPath) {
            @Override
            public SourceMetadata metadata(StorageObject object) {
                if (otherFailure != null) {
                    throw otherFailure;
                }
                if (staleWhileListings.test(provider.listCallCount.get())) {
                    throw stale.apply(object);
                }
                return super.metadata(object);
            }
        };
        String glob = "s3://bucket/data/*.parquet";
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver resolver = createResolverWithReader(provider, reader, cacheService);
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(
                resolver,
                List.of(glob),
                Map.of(glob, new HashMap<>(configFor(FormatReader.SchemaResolution.UNION_BY_NAME))),
                future
            );
            try {
                return new ChangedDuringResolution(future.actionGet(30, TimeUnit.SECONDS), null, provider.listCallCount.get());
            } catch (Exception e) {
                return new ChangedDuringResolution(null, e, provider.listCallCount.get());
            }
        }
    }

    /**
     * A read during resolution finds the object rewritten since its listing was cached. Nothing has run yet, so resolution
     * drops the cached listing and resolves once more: it lists the store again and succeeds.
     */
    public void testObjectChangedDuringResolutionListsAgainAndSucceeds() throws Exception {
        // Changed until the store is listed again, which is what a rewrite looks like through a cached listing.
        ChangedDuringResolution outcome = resolveWithChangedReads(listings -> listings < 2, null);
        assertNull(outcome.failure());
        assertEquals(2, soleResolvedSource(outcome.resolution(), "s3://bucket/data/*.parquet").fileList().fileCount());
        assertEquals("the failure dropped the cached listing, so the second pass listed again", 2, outcome.listings());
    }

    /** The retry runs once: an object that is still changed on the second pass fails the resolution with the condition. */
    public void testObjectChangedTwiceDuringResolutionIsReturned() throws Exception {
        ChangedDuringResolution outcome = resolveWithChangedReads(listings -> true, null);
        assertNotNull(outcome.failure());
        assertTrue(ExternalException.hasCondition(outcome.failure(), ExternalException.Condition.OBJECT_CHANGED));
        assertEquals("two passes, no third", 2, outcome.listings());
    }

    /** Only a stale cached object is retried: any other failure during resolution is returned after one pass. */
    public void testOtherFailureDuringResolutionIsNotRetried() throws Exception {
        ChangedDuringResolution outcome = resolveWithChangedReads(listings -> false, new IllegalStateException("not an object change"));
        assertNotNull(outcome.failure());
        assertFalse(ExternalException.hasCondition(outcome.failure(), ExternalException.Condition.OBJECT_CHANGED));
        assertEquals(1, outcome.listings());
    }

    /**
     * A read during resolution finds the object gone since its listing was cached. Nothing has run yet, so resolution
     * drops the cached listing and resolves once more: it lists the store again and succeeds.
     */
    public void testObjectNotFoundDuringResolutionListsAgainAndSucceeds() throws Exception {
        ChangedDuringResolution outcome = resolveWithMissingReads(listings -> listings < 2);
        assertNull(outcome.failure());
        assertEquals(2, soleResolvedSource(outcome.resolution(), "s3://bucket/data/*.parquet").fileList().fileCount());
        assertEquals("the failure dropped the cached listing, so the second pass listed again", 2, outcome.listings());
    }

    /** The retry runs once: an object that is still missing on the second pass fails the resolution with the condition. */
    public void testObjectNotFoundTwiceDuringResolutionIsReturned() throws Exception {
        ChangedDuringResolution outcome = resolveWithMissingReads(listings -> true);
        assertNotNull(outcome.failure());
        assertTrue(ExternalException.hasCondition(outcome.failure(), ExternalException.Condition.OBJECT_NOT_FOUND));
        assertEquals("two passes, no third", 2, outcome.listings());
    }

    /**
     * Concurrent UNION_BY_NAME resolves of the same glob (no hints) must issue one LIST.
     * {@code Cache.computeIfAbsent} single-flights that key. Different WHERE clauses still
     * produce different {@code ListingCacheKey}s. Skip-cache fails this ({@code listCallCount}
     * equals thread count). The loader does not return until every tester is inside
     * {@code resolve()}.
     */
    public void testConcurrentUnionByNameResolvesIssueOneListing() throws Exception {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/a.parquet", schema);
        schemasByPath.put("s3://bucket/data/b.parquet", schema);
        List<StorageEntry> listing = List.of(entry("s3://bucket/data/a.parquet", 100), entry("s3://bucket/data/b.parquet", 200));
        final int threadCount = 8;
        AtomicInteger inResolve = new AtomicInteger();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountingStorageProvider countingProvider = new CountingStorageProvider(Map.of("s3://bucket/data/", listing), schemasByPath) {
            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
                // Never throw from here: the listing cache only completes its in-flight entry for an Exception, so an
                // Error (such as the one assertBusy raises) would leave every other resolver waiting on it forever and
                // surface only as "did not finish". Record the cause and carry on instead.
                if (waitUntil(() -> inResolve.get() == threadCount, 20, TimeUnit.SECONDS) == false) {
                    failure.compareAndSet(
                        null,
                        new AssertionError(
                            "LIST must wait until every resolver thread is in resolve(), but only " + inResolve.get() + " were"
                        )
                    );
                }
                return super.listObjects(prefix, recursive);
            }
        };

        String glob = "s3://bucket/data/*.parquet";
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threadCount);
        CyclicBarrier aligned = new CyclicBarrier(threadCount);
        ExecutorService exec = Executors.newFixedThreadPool(threadCount);
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver resolver = createResolverWithCache(countingProvider, schemasByPath, cacheService);
            for (int i = 0; i < threadCount; i++) {
                exec.submit(() -> {
                    try {
                        start.await();
                        aligned.await(30, TimeUnit.SECONDS);
                        inResolve.incrementAndGet();
                        try {
                            Map<String, Map<String, Object>> pathConfigs = Map.of(
                                glob,
                                new HashMap<>(configFor(FormatReader.SchemaResolution.UNION_BY_NAME))
                            );
                            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
                            resolvePaths(resolver, List.of(glob), pathConfigs, future);
                            ExternalSourceResolution resolution = future.actionGet(30, TimeUnit.SECONDS);
                            assertNotNull(soleResolvedSource(resolution, glob));
                            assertEquals(2, soleResolvedSource(resolution, glob).fileList().fileCount());
                        } finally {
                            inResolve.decrementAndGet();
                        }
                    } catch (Throwable t) {
                        failure.compareAndSet(null, t);
                    } finally {
                        done.countDown();
                    }
                });
            }
            start.countDown();
            boolean finished = done.await(60, TimeUnit.SECONDS);
            Throwable t = failure.get();
            if (finished == false) {
                throw new AssertionError("concurrent UNION_BY_NAME resolves did not finish", t);
            }
            if (t != null) {
                throw new AssertionError("concurrent UNION_BY_NAME resolve failed", t);
            }
            assertEquals("concurrent UNION_BY_NAME resolves of the same glob must issue one LIST", 1, countingProvider.listCallCount.get());
        } finally {
            exec.shutdownNow();
        }
    }

    /**
     * A {@code file_exclusions} drop from a listing with files is logged where the listing is made and reaches the
     * response on neither the cold resolve nor the cached one.
     */
    public void testListingCacheCarriesNoExclusionNoticeOnEitherResolve() throws Exception {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
        Map<String, List<DatasetField>> schemasByPath = Map.of("s3://bucket/data/a.parquet", schema);
        List<StorageEntry> listing = List.of(entry("s3://bucket/data/a.parquet", 100), entry("s3://bucket/data/_SUCCESS", 0));
        CountingStorageProvider countingProvider = new CountingStorageProvider(Map.of("s3://bucket/data/", listing), schemasByPath);
        String glob = "s3://bucket/data/*";
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.UNION_BY_NAME));
        config.put("format", "parquet");
        Map<String, Map<String, Object>> pathConfigs = Map.of(glob, config);

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver resolver = createResolverWithCache(countingProvider, schemasByPath, cacheService);

            PlainActionFuture<ExternalSourceResolution> first = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(glob), pathConfigs, first);
            ExternalSourceResolution res1 = first.actionGet();
            assertEquals(1, soleResolvedSource(res1, glob).fileList().fileCount());
            assertEquals(List.of(), soleResolvedSource(res1, glob).fileList().listingWarnings());
            assertEquals("the exclusion is not a response warning", List.of(), res1.warnings());
            int listCallsAfterFirst = countingProvider.listCallCount.get();
            assertTrue("first resolve must list", listCallsAfterFirst > 0);

            PlainActionFuture<ExternalSourceResolution> second = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(glob), pathConfigs, second);
            ExternalSourceResolution res2 = second.actionGet();
            assertEquals(1, soleResolvedSource(res2, glob).fileList().fileCount());
            assertEquals(List.of(), soleResolvedSource(res2, glob).fileList().listingWarnings());
            assertEquals("second resolve must be a listing cache hit", listCallsAfterFirst, countingProvider.listCallCount.get());
            assertEquals("nor on a cached listing", List.of(), res2.warnings());
        }
    }

    public void testAggregateFileStatisticsAcceptsCachedAndUncachedShapes() {
        long uncachedRowCount = 42L;
        long cachedRowCount = 58L;

        SourceMetadata uncached = new SourceMetadata() {
            @Override
            public List<DatasetField> schema() {
                return List.of();
            }

            @Override
            public String sourceType() {
                return "parquet";
            }

            @Override
            public String location() {
                return "s3://bucket/uncached.parquet";
            }

            @Override
            public Optional<SourceStatistics> statistics() {
                return Optional.of(statsOf(uncachedRowCount));
            }
        };

        Map<String, Object> cachedFlatStats = SourceStatisticsSerializer.embedStatistics(Map.of(), statsOf(cachedRowCount));
        SourceMetadata cached = new SourceMetadata() {
            @Override
            public List<DatasetField> schema() {
                return List.of();
            }

            @Override
            public String sourceType() {
                return "parquet";
            }

            @Override
            public String location() {
                return "s3://bucket/cached.parquet";
            }

            @Override
            public Map<String, Object> sourceMetadata() {
                return cachedFlatStats;
            }
        };

        Map<String, Object> merged = ExternalSourceResolver.aggregateFileStatistics(List.of(uncached, cached), true);
        assertNotNull(merged);
        assertEquals(uncachedRowCount + cachedRowCount, ((Number) merged.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());

        SourceMetadata missing = new SourceMetadata() {
            @Override
            public List<DatasetField> schema() {
                return List.of();
            }

            @Override
            public String sourceType() {
                return "parquet";
            }

            @Override
            public String location() {
                return "s3://bucket/missing.parquet";
            }
        };
        assertNull(ExternalSourceResolver.aggregateFileStatistics(List.of(uncached, cached, missing), true));
    }

    private static SourceStatistics statsOf(long rowCount) {
        return new SourceStatistics() {
            @Override
            public OptionalLong rowCount() {
                return OptionalLong.of(rowCount);
            }

            @Override
            public OptionalLong sizeInBytes() {
                return OptionalLong.empty();
            }
        };
    }

    public void testAggregateFileStatisticsMergesColumnStatsAcrossShapes() {
        String col = "eventDate";
        long uncachedRowCount = 100L;
        long cachedRowCount = 200L;
        long uncachedNullCount = 5L;
        long cachedNullCount = 3L;
        long uncachedMin = 10L;
        long uncachedMax = 100L;
        long cachedMin = 50L;
        long cachedMax = 200L;

        SourceStatistics uncachedStats = statsWithColumn(uncachedRowCount, col, uncachedNullCount, uncachedMin, uncachedMax);
        SourceMetadata uncached = new SourceMetadata() {
            @Override
            public List<DatasetField> schema() {
                return List.of();
            }

            @Override
            public String sourceType() {
                return "parquet";
            }

            @Override
            public String location() {
                return "s3://bucket/uncached.parquet";
            }

            @Override
            public Optional<SourceStatistics> statistics() {
                return Optional.of(uncachedStats);
            }
        };

        Map<String, Object> cachedFlatStats = SourceStatisticsSerializer.embedStatistics(
            Map.of(),
            statsWithColumn(cachedRowCount, col, cachedNullCount, cachedMin, cachedMax)
        );
        SourceMetadata cached = new SourceMetadata() {
            @Override
            public List<DatasetField> schema() {
                return List.of();
            }

            @Override
            public String sourceType() {
                return "parquet";
            }

            @Override
            public String location() {
                return "s3://bucket/cached.parquet";
            }

            @Override
            public Map<String, Object> sourceMetadata() {
                return cachedFlatStats;
            }
        };

        Map<String, Object> merged = ExternalSourceResolver.aggregateFileStatistics(List.of(uncached, cached), true);
        assertNotNull(merged);
        assertEquals(uncachedRowCount + cachedRowCount, ((Number) merged.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
        assertEquals(
            uncachedNullCount + cachedNullCount,
            ((Number) merged.get(SourceStatisticsSerializer.columnNullCountKey(col))).longValue()
        );
        assertEquals(uncachedMin, ((Number) merged.get(SourceStatisticsSerializer.columnMinKey(col))).longValue());
        assertEquals(cachedMax, ((Number) merged.get(SourceStatisticsSerializer.columnMaxKey(col))).longValue());
    }

    private static SourceStatistics statsWithColumn(long rowCount, String columnName, long nullCount, long min, long max) {
        SourceStatistics.ColumnStatistics colStats = new SourceStatistics.ColumnStatistics() {
            @Override
            public OptionalLong nullCount() {
                return OptionalLong.of(nullCount);
            }

            @Override
            public OptionalLong distinctCount() {
                return OptionalLong.empty();
            }

            @Override
            public Optional<Object> minValue() {
                return Optional.of(min);
            }

            @Override
            public Optional<Object> maxValue() {
                return Optional.of(max);
            }
        };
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
            public Optional<Map<String, ColumnStatistics>> columnStatistics() {
                return Optional.of(Map.of(columnName, colStats));
            }
        };
    }

    public void testSingleFileSchemaCacheHitAfterMiss() throws Exception {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/single.parquet", schema);

        CountingStorageProvider countingProvider = new CountingStorageProvider(Map.of(), schemasByPath);

        Settings settings = Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings)) {
            ExternalSourceResolver resolver = createResolverWithCache(countingProvider, schemasByPath, cacheService);

            PlainActionFuture<ExternalSourceResolution> f1 = new PlainActionFuture<>();
            resolvePaths(resolver, List.of("s3://bucket/data/single.parquet"), Map.of(), f1);
            ExternalSourceResolution res1 = f1.actionGet();
            assertNotNull(soleResolvedSource(res1, "s3://bucket/data/single.parquet"));
            assertEquals(1, soleResolvedSource(res1, "s3://bucket/data/single.parquet").fileList().fileCount());

            Map<String, Object> stats1 = cacheService.usageStats();
            assertEquals(1L, stats1.get("schema_cache.misses"));
            assertEquals(0L, stats1.get("schema_cache.hits"));
            assertEquals(1, stats1.get("schema_cache.count"));

            PlainActionFuture<ExternalSourceResolution> f2 = new PlainActionFuture<>();
            resolvePaths(resolver, List.of("s3://bucket/data/single.parquet"), Map.of(), f2);
            ExternalSourceResolution res2 = f2.actionGet();
            assertNotNull(soleResolvedSource(res2, "s3://bucket/data/single.parquet"));
            assertEquals(1, soleResolvedSource(res2, "s3://bucket/data/single.parquet").fileList().fileCount());

            Map<String, Object> stats2 = cacheService.usageStats();
            assertEquals(1L, stats2.get("schema_cache.misses"));
            assertEquals(1L, stats2.get("schema_cache.hits"));
            assertEquals(1, stats2.get("schema_cache.count"));
        }
    }

    /**
     * A warm single-file resolve must be zero-I/O: the file-metadata cache holds {length, mtime} within
     * the file-metadata TTL, so the second resolve reuses the cached metadata and issues no object probe.
     * This is the amortization lever removing the per-query warm-path metadata probe.
     */
    public void testSingleFileMetadataCacheEliminatesWarmProbe() throws Exception {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/single.parquet", schema);

        CountingStorageProvider countingProvider = new CountingStorageProvider(Map.of(), schemasByPath);

        Settings settings = Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings)) {
            ExternalSourceResolver resolver = createResolverWithCache(countingProvider, schemasByPath, cacheService);

            PlainActionFuture<ExternalSourceResolution> f1 = new PlainActionFuture<>();
            resolvePaths(resolver, List.of("s3://bucket/data/single.parquet"), Map.of(), f1);
            assertNotNull(soleResolvedSource(f1.actionGet(), "s3://bucket/data/single.parquet"));
            assertEquals("cold resolve probes the object exactly once", 1, countingProvider.metadataProbeCount.get());

            Map<String, Object> stats1 = cacheService.usageStats();
            assertEquals(1L, stats1.get("file_metadata_cache.misses"));
            assertEquals(0L, stats1.get("file_metadata_cache.hits"));
            assertEquals(1, stats1.get("file_metadata_cache.count"));

            PlainActionFuture<ExternalSourceResolution> f2 = new PlainActionFuture<>();
            resolvePaths(resolver, List.of("s3://bucket/data/single.parquet"), Map.of(), f2);
            ExternalSourceResolution res2 = f2.actionGet();
            assertNotNull(soleResolvedSource(res2, "s3://bucket/data/single.parquet"));
            assertEquals(1, soleResolvedSource(res2, "s3://bucket/data/single.parquet").fileList().fileCount());
            assertEquals("warm resolve issues zero additional probes", 1, countingProvider.metadataProbeCount.get());

            Map<String, Object> stats2 = cacheService.usageStats();
            assertEquals(1L, stats2.get("file_metadata_cache.misses"));
            assertEquals(1L, stats2.get("file_metadata_cache.hits"));
            assertEquals(1, stats2.get("file_metadata_cache.count"));
        }
    }

    /**
     * The file-metadata cache is bounded by a hard {@code expireAfterWrite} TTL (the listing TTL, since it
     * is freshness-discovery like listing), so once the entry expires the next resolve must re-probe the
     * object — mtime is a version token, not a second freshness clock, and staleness is bounded by the TTL.
     */
    public void testSingleFileMetadataCacheReprobesAfterTtlExpiry() throws Exception {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER));
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/single.parquet", schema);

        CountingStorageProvider countingProvider = new CountingStorageProvider(Map.of(), schemasByPath);

        // The file-metadata cache is freshness-discovery (like listing) and shares the listing TTL, so a
        // short listing TTL is what expires it and forces the re-probe.
        Settings settings = Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "500ms")
            .build();

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings)) {
            ExternalSourceResolver resolver = createResolverWithCache(countingProvider, schemasByPath, cacheService);

            PlainActionFuture<ExternalSourceResolution> f1 = new PlainActionFuture<>();
            resolvePaths(resolver, List.of("s3://bucket/data/single.parquet"), Map.of(), f1);
            assertNotNull(soleResolvedSource(f1.actionGet(), "s3://bucket/data/single.parquet"));
            assertEquals(1, countingProvider.metadataProbeCount.get());

            // Let the entry expire (it remains lazily cached but is TTL-dead), then resolve again.
            Thread.sleep(1200);

            PlainActionFuture<ExternalSourceResolution> f2 = new PlainActionFuture<>();
            resolvePaths(resolver, List.of("s3://bucket/data/single.parquet"), Map.of(), f2);
            assertNotNull(soleResolvedSource(f2.actionGet(), "s3://bucket/data/single.parquet"));
            assertEquals("expired metadata entry must be re-probed", 2, countingProvider.metadataProbeCount.get());

            Map<String, Object> stats = cacheService.usageStats();
            assertEquals(2L, stats.get("file_metadata_cache.misses"));
        }
    }

    /**
     * A resolve past the file-metadata interval asks the store for the length and modification time again
     * instead of serving the cached pair. The schema and statistics stay shared; only the metadata is re-read.
     */
    public void testAResolvePastTheMetadataIntervalConsultsTheStore() throws Exception {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/single.parquet", schema);

        CountingStorageProvider countingProvider = new CountingStorageProvider(Map.of(), schemasByPath);

        Settings settings = Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            // The file-metadata cache shares the listing clock, so a window this short puts every
            // resolve past it -- which is the state these assertions are about.
            .put("esql.external.cache.listing.ttl", "1ms")
            .build();

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings)) {
            ExternalSourceResolver resolver = createResolverWithCache(countingProvider, schemasByPath, cacheService);

            PlainActionFuture<ExternalSourceResolution> f1 = new PlainActionFuture<>();
            resolvePaths(resolver, List.of("s3://bucket/data/single.parquet"), Map.of(), f1);
            assertNotNull(soleResolvedSource(f1.actionGet(), "s3://bucket/data/single.parquet"));
            assertEquals("cold resolve probes the object", 1, countingProvider.metadataProbeCount.get());
            assertEquals("the cold resolve is a schema miss", 1L, cacheService.usageStats().get("schema_cache.misses"));

            safeSleep(10);  // Cross the file-metadata window, so this resolve asks storage rather than being answered from it.
            PlainActionFuture<ExternalSourceResolution> f2 = new PlainActionFuture<>();
            resolvePaths(resolver, List.of("s3://bucket/data/single.parquet"), Map.of(), f2);
            ExternalSourceResolution res2 = f2.actionGet();
            assertNotNull(soleResolvedSource(res2, "s3://bucket/data/single.parquet"));
            assertEquals(1, soleResolvedSource(res2, "s3://bucket/data/single.parquet").fileList().fileCount());
            assertEquals("warm resolve probes again", 2, countingProvider.metadataProbeCount.get());
            assertEquals(
                "the schema still comes from the cache: the probe is retaken, the derived facts are not",
                1L,
                cacheService.usageStats().get("schema_cache.hits")
            );
            assertEquals("and no second schema miss", 1L, cacheService.usageStats().get("schema_cache.misses"));
        }
    }

    /**
     * The strict rail reads a declared schema rather than inferring one, but it still consults the cached
     * physical schema as a coercibility oracle, so it re-reads the object's metadata past the interval exactly
     * as the inferred rail does.
     */
    public void testTheStrictRailConsultsTheStorePastTheMetadataInterval() throws Exception {
        String file = "s3://bucket/data/strict.parquet";
        Map<String, List<DatasetField>> schemasByPath = Map.of(file, List.of(attr("n", DataType.LONG)));
        CountingStorageProvider provider = new CountingStorageProvider(Map.of(), schemasByPath);

        Map<String, DatasetFieldMapping> props = new LinkedHashMap<>();
        props.put("n", new DatasetFieldMapping("long", null));
        DatasetMapping mapping = new DatasetMapping(new DatasetMapping.Mappings(DatasetMapping.Dynamic.FALSE, props));

        Settings settings = Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            // The file-metadata cache shares the listing clock, so a window this short puts every
            // resolve past it -- which is the state these assertions are about.
            .put("esql.external.cache.listing.ttl", "1ms")
            .build();

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings)) {
            ExternalSourceResolver resolver = createResolverWithCache(provider, schemasByPath, cacheService);

            for (int i = 1; i <= 2; i++) {
                safeSleep(10);  // Cross the file-metadata window, so this resolve asks storage rather than being answered from it.
                PlainActionFuture<ExternalSourceResolution> f = new PlainActionFuture<>();
                resolvePaths(resolver, List.of(file), Map.of(file, new HashMap<>()), null, Map.of(file, mapping), null, f);
                assertNotNull(soleResolvedSource(f.actionGet(), file));
                assertEquals("strict resolve " + i + " probes the object", i, provider.metadataProbeCount.get());
            }
        }
    }

    /**
     * A provider that reports no modification time still resolves on the strict rail. gRPC/Flight and the GCS and
     * Azure fixtures report none, and whether the pair is cached or read on this resolve, the answer reaches key
     * derivation the same way: EPOCH standing in for a missing time is what keeps the derived key buildable.
     */
    public void testStrictResolveSucceedsWhenTheProviderReportsNoModificationTime() throws Exception {
        String file = "s3://bucket/data/strict.parquet";
        Map<String, List<DatasetField>> schemasByPath = Map.of(file, List.of(attr("n", DataType.LONG)));
        NoModificationTimeStorageProvider provider = new NoModificationTimeStorageProvider(schemasByPath);

        Map<String, DatasetFieldMapping> props = new LinkedHashMap<>();
        props.put("n", new DatasetFieldMapping("long", null));
        DatasetMapping mapping = new DatasetMapping(new DatasetMapping.Mappings(DatasetMapping.Dynamic.FALSE, props));

        Settings settings = Settings.builder().put("esql.external.cache.size", "10mb").put("esql.external.cache.enabled", true).build();

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings)) {
            ExternalSourceResolver resolver = createResolverWithCache(provider, schemasByPath, cacheService);

            PlainActionFuture<ExternalSourceResolution> f = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(file), Map.of(file, new HashMap<>()), null, Map.of(file, mapping), null, f);
            assertNotNull("a missing modification time is not a failure to resolve", soleResolvedSource(f.actionGet(), file));
        }
    }

    /**
     * A metadata read that cannot be performed is not an answer, so it must not be reported as a refusal. The
     * point is that it never fails open: an outage propagates as an outage instead of a serve from what the
     * stores still hold.
     */
    public void testAnOutageDuringTheProbeFailsTheResolveRatherThanServing() throws Exception {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER));
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/single.parquet", schema);

        RevocableStorageProvider provider = new RevocableStorageProvider(schemasByPath, Condition.STORE_UNAVAILABLE);

        Settings settings = Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            // The file-metadata cache shares the listing clock, so a window this short puts every
            // resolve past it -- which is the state these assertions are about.
            .put("esql.external.cache.listing.ttl", "1ms")
            .build();

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings)) {
            ExternalSourceResolver resolver = createResolverWithCache(provider, schemasByPath, cacheService);

            PlainActionFuture<ExternalSourceResolution> cold = new PlainActionFuture<>();
            resolvePaths(resolver, List.of("s3://bucket/data/single.parquet"), Map.of(), cold);
            assertNotNull(soleResolvedSource(cold.actionGet(), "s3://bucket/data/single.parquet"));

            provider.readRevoked.set(true);

            safeSleep(10);  // Cross the file-metadata window, so this resolve asks storage rather than being answered from it.
            PlainActionFuture<ExternalSourceResolution> warm = new PlainActionFuture<>();
            resolvePaths(resolver, List.of("s3://bucket/data/single.parquet"), Map.of(), warm);
            Exception e = expectThrows(Exception.class, warm::actionGet);
            ExternalException unavailable = (ExternalException) ExceptionsHelper.unwrapCause(e);
            assertEquals(
                "an unavailable store must not be reported as a refusal, nor swallowed into a warm serve",
                Condition.STORE_UNAVAILABLE,
                unavailable.condition()
            );
        }
    }

    /**
     * The case no cache key can represent: every component of the key is unchanged and the store has begun
     * refusing the object, so only asking it detects that — which the resolve does past the interval.
     */
    public void testAStoreRefusalPastTheMetadataIntervalSurfaces() throws Exception {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD));
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/single.parquet", schema);

        RevocableStorageProvider provider = new RevocableStorageProvider(schemasByPath);

        Settings settings = Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            // The file-metadata cache shares the listing clock, so a window this short puts every
            // resolve past it -- which is the state these assertions are about.
            .put("esql.external.cache.listing.ttl", "1ms")
            .build();

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings)) {
            ExternalSourceResolver resolver = createResolverWithCache(provider, schemasByPath, cacheService);

            PlainActionFuture<ExternalSourceResolution> cold = new PlainActionFuture<>();
            resolvePaths(resolver, List.of("s3://bucket/data/single.parquet"), Map.of(), cold);
            assertNotNull(soleResolvedSource(cold.actionGet(), "s3://bucket/data/single.parquet"));
            assertEquals("cold resolve probes the object", 1, provider.metadataProbeCount.get());

            // The store begins refusing this object. Nothing in the dataset's own configuration changes, so no
            // component of any cache key moves.
            provider.readRevoked.set(true);

            safeSleep(10);  // Cross the file-metadata window, so this resolve asks storage rather than being answered from it.
            PlainActionFuture<ExternalSourceResolution> warm = new PlainActionFuture<>();
            resolvePaths(resolver, List.of("s3://bucket/data/single.parquet"), Map.of(), warm);
            ExternalClientException denied = expectThrows(ExternalClientException.class, warm::actionGet);
            assertEquals(Condition.ACCESS_DENIED, denied.condition());
        }
    }

    public void testSingleFileCacheDisabledBypassesCache() throws Exception {
        List<DatasetField> schema = List.of(attr("val", DataType.LONG));
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/d/file.parquet", schema);

        CountingStorageProvider countingProvider = new CountingStorageProvider(Map.of(), schemasByPath);

        Settings settings = Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", false)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings)) {
            ExternalSourceResolver resolver = createResolverWithCache(countingProvider, schemasByPath, cacheService);

            for (int i = 0; i < 3; i++) {
                PlainActionFuture<ExternalSourceResolution> f = new PlainActionFuture<>();
                resolvePaths(resolver, List.of("s3://bucket/d/file.parquet"), Map.of(), f);
                ExternalSourceResolution res = f.actionGet();
                assertNotNull(soleResolvedSource(res, "s3://bucket/d/file.parquet"));
            }

            Map<String, Object> stats = cacheService.usageStats();
            assertEquals("schema cache should have no entries when disabled", 0, stats.get("schema_cache.count"));
            assertEquals("file metadata cache should have no entries when disabled", 0, stats.get("file_metadata_cache.count"));
            assertEquals("schema cache should have no hits when disabled", 0L, stats.get("schema_cache.hits"));
            assertEquals("schema cache should have no misses when disabled", 0L, stats.get("schema_cache.misses"));
            assertEquals(
                "disabled cache must not eliminate the probe — one probe per resolve",
                3,
                countingProvider.metadataProbeCount.get()
            );
        }
    }

    public void testCacheDisabledCallsLoaderEveryTime() throws Exception {
        List<DatasetField> schema = List.of(attr("val", DataType.LONG));
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/d/x.parquet", schema);

        List<StorageEntry> listing = List.of(entry("s3://bucket/d/x.parquet", 50));

        CountingStorageProvider countingProvider = new CountingStorageProvider(Map.of("s3://bucket/d/", listing), schemasByPath);

        Settings settings = Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", false)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings)) {
            ExternalSourceResolver resolver = createResolverWithCache(countingProvider, schemasByPath, cacheService);

            for (int i = 0; i < 3; i++) {
                PlainActionFuture<ExternalSourceResolution> f = new PlainActionFuture<>();
                resolvePaths(resolver, List.of("s3://bucket/d/*.parquet"), Map.of(), f);
                f.actionGet();
            }

            assertEquals(
                "listing loader should be called on every resolve when cache is disabled",
                3,
                countingProvider.listCallCount.get()
            );
        }
    }

    /**
     * Regression test for #147371: single-file caching path must not NPE when
     * StorageObject.lastModified() returns null (e.g. gRPC/Flight, GCS/Azure fixtures).
     */
    public void testSingleFileCacheWithNullLastModifiedDoesNotThrow() throws Exception {
        List<DatasetField> schema = List.of(attr("id", DataType.INTEGER));
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/null-mtime.parquet", schema);

        NullMtimeStorageProvider nullMtimeProvider = new NullMtimeStorageProvider(schemasByPath);

        Settings settings = Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(settings)) {
            ExternalSourceResolver resolver = createResolverWithCache(nullMtimeProvider, schemasByPath, cacheService);

            PlainActionFuture<ExternalSourceResolution> f1 = new PlainActionFuture<>();
            resolvePaths(resolver, List.of("s3://bucket/data/null-mtime.parquet"), Map.of(), f1);
            ExternalSourceResolution res1 = f1.actionGet();
            assertNotNull(soleResolvedSource(res1, "s3://bucket/data/null-mtime.parquet"));
            assertEquals(1, soleResolvedSource(res1, "s3://bucket/data/null-mtime.parquet").fileList().fileCount());

            // Second resolve should hit the cache without NPE
            PlainActionFuture<ExternalSourceResolution> f2 = new PlainActionFuture<>();
            resolvePaths(resolver, List.of("s3://bucket/data/null-mtime.parquet"), Map.of(), f2);
            ExternalSourceResolution res2 = f2.actionGet();
            assertNotNull(soleResolvedSource(res2, "s3://bucket/data/null-mtime.parquet"));

            Map<String, Object> stats = cacheService.usageStats();
            assertEquals(1L, stats.get("schema_cache.misses"));
            assertEquals(1L, stats.get("schema_cache.hits"));
        }
    }

    // ===== Helpers =====

    private static DatasetField attr(String name, DataType type) {
        return datasetColumn(name, type, false);
    }

    /**
     * A one-column footer harvest. The source type is derived from the location's extension so a {@code .csv}
     * fixture does not claim to be Parquet: the text and footer folds differ on whether an absent per-column
     * stat means "all rows null", so a fixture whose extension and {@code sourceType()} disagree would be
     * asserting against a fold the file's own format never takes.
     */
    private static SourceMetadata fileWithColumn(String location, DataType type, long min, long max) {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        stats.put(SourceStatisticsSerializer.columnMinKey("x"), min);
        stats.put(SourceStatisticsSerializer.columnMaxKey("x"), max);
        stats.put(SourceStatisticsSerializer.columnValueCountKey("x"), 2L);
        stats.put(SourceStatisticsSerializer.columnNullCountKey("x"), 0L);
        return new SimpleSourceMetadata(List.of(attr("x", type)), sourceTypeOf(location), location, null, null, stats, null);
    }

    private static SourceMetadata fileWithAllNullColumn(String location, DataType type) {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 2L);
        stats.put(SourceStatisticsSerializer.columnValueCountKey("x"), 0L);
        stats.put(SourceStatisticsSerializer.columnNullCountKey("x"), 2L);
        return new SimpleSourceMetadata(List.of(attr("x", type)), sourceTypeOf(location), location, null, null, stats, null);
    }

    /** The fixture's format, taken from its extension, so a harvest never misreports which reader produced it. */
    private static String sourceTypeOf(String location) {
        int dot = location.lastIndexOf('.');
        assertThat("fixture location must carry a format extension: " + location, dot, greaterThan(0));
        return location.substring(dot + 1);
    }

    private static int[] identityIndex(int size) {
        int[] idx = new int[size];
        for (int i = 0; i < size; i++) {
            idx[i] = i;
        }
        return idx;
    }

    private static StorageEntry entry(String path, long length) {
        return new StorageEntry(StoragePath.of(path), length, Instant.EPOCH);
    }

    /**
     * Builds a resolver whose storage provider claims no config keys, so any key not in
     * {@link FileSourceFactory#COORDINATOR_KEYS} or the format reader's recognised set is
     * rejected by {@code validateConfig}. {@code readerCallCount} is incremented on every
     * {@link FormatReader#metadata} call.
     */
    private ExternalSourceResolver createStrictValidationResolver(
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, List<StorageEntry>> listingsByPrefix,
        AtomicInteger readerCallCount
    ) {
        StubFormatReader formatReader = new StubFormatReader(schemasByPath) {
            @Override
            public SourceMetadata metadata(StorageObject object) {
                readerCallCount.incrementAndGet();
                return super.metadata(object);
            }
        };
        StubStorageProvider storageProvider = new StubStorageProvider(listingsByPrefix, schemasByPath);

        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of("parquet", ".parquet"));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                // noConfigKeys: the storage provider claims no config keys, so any unknown key
                // is not consumed here and must be caught by ConfigKeyValidator.
                return Map.of("s3", StorageProviderFactory.noConfigKeys(() -> storageProvider));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of("parquet", (s, bf) -> formatReader);
            }
        };

        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceCapabilities capabilities = DataSourceCapabilities.build(plugins);
        DataSourceModule module = new DataSourceModule(
            plugins,
            capabilities,
            Settings.EMPTY,
            blockFactory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false
        );
        return new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module, Settings.EMPTY, null);
    }

    private ExternalSourceResolution resolveMultiFile(
        String globPattern,
        Map<String, List<DatasetField>> schemasByPath,
        List<StorageEntry> listing
    ) throws Exception {
        return resolveMultiFileWithConfig(globPattern, schemasByPath, listing, Map.of());
    }

    private ExternalSourceResolution resolveMultiFileWithConfig(
        String globPattern,
        Map<String, List<DatasetField>> schemasByPath,
        List<StorageEntry> listing,
        Map<String, Object> config
    ) throws Exception {
        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
        StoragePath sp = StoragePath.of(globPattern);
        listingsByPrefix.put(sp.patternPrefix().toString(), listing);

        ExternalSourceResolver resolver = createResolver(schemasByPath, listingsByPrefix);
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();

        // The lifting treats a missing path key and a present-but-empty config map identically
        // (see resolvePaths: pathConfigs.getOrDefault(path, Map.of())), so always forward the
        // per-path config — no special-casing the empty case.
        resolvePaths(resolver, List.of(globPattern), Map.of(globPattern, new HashMap<>(config)), future);
        return future.actionGet();
    }

    /**
     * Resolves a resource (glob or comma list) with listings keyed by each glob segment's
     * {@link StoragePath#patternPrefix()}. Literals exist via {@code schemasByPath}.
     */
    private ExternalSourceResolution resolveResourceWithConfig(
        String resource,
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, List<StorageEntry>> listingsByPrefix,
        Map<String, Object> config
    ) throws Exception {
        ExternalSourceResolver resolver = createResolver(schemasByPath, listingsByPrefix);
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(resource), Map.of(resource, new HashMap<>(config)), future);
        return future.actionGet();
    }

    /**
     * Dedicated {@code my_schema.parquet} outside {@code events/}, plus two glob files whose own
     * inferred schema is narrower. FFW must take the schema file as {@code path(0)} and pin it.
     */
    private void assertFfwDedicatedSchemaFileAndRecursiveGlob(String resource, Map<String, Object> config) throws Exception {
        List<DatasetField> schemaFile = List.of(attr("id", DataType.INTEGER), attr("extra", DataType.KEYWORD));
        List<DatasetField> eventSchema = List.of(attr("id", DataType.INTEGER));
        String schemaPath = "s3://bucket/my_schema.parquet";
        String a = "s3://bucket/events/2024/a.parquet";
        String z = "s3://bucket/events/2024/z.parquet";

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put(schemaPath, schemaFile);
        schemasByPath.put(a, eventSchema);
        schemasByPath.put(z, eventSchema);

        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
        listingsByPrefix.put(
            StoragePath.of("s3://bucket/events/" + "**/*.parquet").patternPrefix().toString(),
            List.of(entry(a, 100), entry(z, 200))
        );

        ExternalSourceResolution resolution = resolveResourceWithConfig(resource, schemasByPath, listingsByPrefix, config);
        ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, resource);
        assertNotNull(resolved);
        FileList fileList = resolved.fileList();
        assertEquals(schemaPath, fileList.path(0).toString());
        assertEquals(3, fileList.fileCount());
        assertEquals(List.of("id", "extra"), resolved.metadata().schema().stream().map(DatasetField::name).toList());
        assertEquals(3, resolved.schemaMap().size());
        for (Map.Entry<StoragePath, SchemaReconciliation.FileSchemaInfo> e : resolved.schemaMap().entrySet()) {
            assertEquals(
                "every FFW entry carries the dedicated schema file, including " + e.getKey(),
                schemaFile,
                e.getValue().fileSchema().attributes()
            );
        }
    }

    /**
     * Resolves a multi-file glob pattern using a StubFormatReader that returns per-file row counts
     * as statistics. This enables testing the aggregated-stats path in resolveMultiFileSource.
     */
    private ExternalSourceResolution resolveMultiFileWithStats(
        String globPattern,
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, Long> rowCountsByPath,
        List<StorageEntry> listing
    ) throws Exception {
        return resolveMultiFileWithStats(globPattern, schemasByPath, rowCountsByPath, listing, Map.of());
    }

    private ExternalSourceResolution resolveMultiFileWithStats(
        String globPattern,
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, Long> rowCountsByPath,
        List<StorageEntry> listing,
        Map<String, Object> config
    ) throws Exception {
        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
        StoragePath sp = StoragePath.of(globPattern);
        listingsByPrefix.put(sp.patternPrefix().toString(), listing);

        StubFormatReaderWithStats formatReader = new StubFormatReaderWithStats(schemasByPath, rowCountsByPath);
        StubStorageProvider storageProvider = new StubStorageProvider(listingsByPrefix, schemasByPath);

        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of("parquet", ".parquet"));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", StorageProviderFactory.noConfigKeys(() -> storageProvider));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of("parquet", (s, bf) -> formatReader);
            }
        };

        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceCapabilities capabilities = DataSourceCapabilities.build(plugins);
        DataSourceModule module = new DataSourceModule(
            plugins,
            capabilities,
            Settings.EMPTY,
            blockFactory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false
        );

        ExternalSourceResolver resolver = new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module);
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        // The lifting treats a missing path key and a present-but-empty config map identically
        // (see resolvePaths: pathConfigs.getOrDefault(path, Map.of())), so always forward the
        // per-path config — no special-casing the empty case.
        resolvePaths(resolver, List.of(globPattern), Map.of(globPattern, new HashMap<>(config)), future);
        return future.actionGet();
    }

    /**
     * The two multi-file schema resolution strategies whose code paths (FFW fast path vs.
     * read-all-and-reconcile path) are covered in this suite. STRICT shares the
     * read-all-and-reconcile path with UNION_BY_NAME, so it is not parameterized here.
     */
    private static final List<FormatReader.SchemaResolution> MULTI_FILE_STRATEGIES = List.of(
        FormatReader.SchemaResolution.FIRST_FILE_WINS,
        FormatReader.SchemaResolution.UNION_BY_NAME
    );

    private static Map<String, Object> configFor(FormatReader.SchemaResolution strategy) {
        return Map.of("schema_resolution", strategy.name().toLowerCase(Locale.ROOT));
    }

    private ExternalSourceResolution resolveSingleFile(String path, Map<String, List<DatasetField>> schemasByPath) throws Exception {
        ExternalSourceResolver resolver = createResolver(schemasByPath, Map.of());
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(path), Map.of(), future);
        return future.actionGet();
    }

    private ExternalSourceResolution resolveSingleFileWithConfig(
        String path,
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, Object> config
    ) throws Exception {
        ExternalSourceResolver resolver = createResolver(schemasByPath, Map.of());
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(path), Map.of(path, new HashMap<>(config)), future);
        return future.actionGet();
    }

    private static Set<String> columnNames(List<DatasetField> schema) {
        return Set.copyOf(schema.stream().map(DatasetField::name).toList());
    }

    private ExternalSourceResolution resolveMultiplePaths(
        List<String> paths,
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, List<StorageEntry>> listingsByPrefix
    ) throws Exception {
        ExternalSourceResolver resolver = createResolver(schemasByPath, listingsByPrefix);
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, paths, Map.of(), future);
        return future.actionGet();
    }

    /**
     * After listing, planning reserves {@link ExternalSourceResolver#listingPlanningCharge} on the request
     * breaker and the query ledger. A limit under that charge trips before any file metadata read.
     */
    public void testListingPlanningChargeMatchesFormulaAndTripsBeforeSchema() throws Exception {
        String glob = "s3://bucket/data/year=*/*.parquet";
        String file1 = "s3://bucket/data/year=2024/f1.parquet";
        String file2 = "s3://bucket/data/year=2025/f2.parquet";
        Map<String, List<DatasetField>> schemas = Map.of(
            file1,
            List.of(attr("id", DataType.INTEGER)),
            file2,
            List.of(attr("id", DataType.INTEGER))
        );
        Map<String, List<StorageEntry>> listings = Map.of("s3://bucket/data/", List.of(entry(file1, 100), entry(file2, 200)));
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.UNION_BY_NAME));

        CircuitBreaker wide = requestBreaker("1gb");
        AtomicInteger metadataReads = new AtomicInteger();
        ExternalSourceResolver resolver = planningResolver(schemas, listings, wide, metadataReads);
        EsqlExecutionInfo info = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ExternalPlanningReservation reservation = bindPlanning(resolver, info, wide);
        long baseline = wide.getUsed();

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>(config)), future);
        ExternalSourceResolution resolution = future.actionGet();
        FileList listing = soleResolvedSource(resolution, glob).fileList();
        assertThat(listing.planningBytes(), greaterThan(listing.estimatedBytes()));
        long expected = ExternalSourceResolver.listingPlanningCharge(listing);
        assertThat(expected, greaterThan(0L));
        assertEquals(baseline + expected, wide.getUsed());
        assertEquals(expected, reservation.queryHeld());
        assertThat(metadataReads.get(), greaterThan(0));

        long limit = expected - 1;
        CircuitBreaker narrow = requestBreaker(limit + "b");
        long tripBaseline = narrow.getUsed();
        AtomicInteger trippedReads = new AtomicInteger();
        ExternalSourceResolver tripped = planningResolver(schemas, listings, narrow, trippedReads);
        EsqlExecutionInfo trippedInfo = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ExternalPlanningReservation trippedReservation = bindPlanning(tripped, trippedInfo, narrow);
        PlainActionFuture<ExternalSourceResolution> trippedFuture = new PlainActionFuture<>();
        resolvePaths(tripped, List.of(glob), Map.of(glob, new HashMap<>(config)), trippedFuture);
        CircuitBreakingException broke = expectThrows(CircuitBreakingException.class, trippedFuture::actionGet);
        assertThat(broke.getMessage(), containsString(EsqlExecutionInfo.EXTERNAL_PLANNING_LABEL));
        assertEquals(0, trippedReads.get());
        // The charge is no longer one atomic call: the walk reserves for the entries it retains AS it retains
        // them, which is what lets a listing this node cannot hold trip partway through rather than once it is
        // built. So a trip on the top-up leaves the walk's own reservation held - those entries really were in
        // heap - and closing the reservation is what returns them.
        assertThat(trippedReservation.queryHeld(), greaterThan(0L));
        trippedReservation.close();
        assertEquals(0L, trippedReservation.queryHeld());
        assertEquals(tripBaseline, narrow.getUsed());
    }

    /**
     * Deep-layout Hive overlay retains the delegate's original partition arrays alongside the new
     * full-file overlay arrays: {@link FileList#planningBytes()} must account for both (plus any
     * overlay warning bytes), and a breaker below the pre-allocated overlay charge must trip before
     * {@link PartitionMetadata#valuedOver} allocates.
     */
    public void testHiveSampleOverlayAccountsDelegateAndOverlayAndTripsLowBreaker() throws Exception {
        int colCount = 6;
        int fileCount = 24;
        String glob = "s3://bucket/deep/*/*/*/*/*/*/*.parquet";
        List<StorageEntry> entries = new ArrayList<>(fileCount);
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        for (int i = 0; i < fileCount; i++) {
            String fVal = i == 0 ? "1" : "text" + i;
            String file = String.format(Locale.ROOT, "s3://bucket/deep/a=%d/b=2/c=3/d=4/e=5/f=%s/part-%02d.parquet", i, fVal, i);
            entries.add(entry(file, 100));
            schemas.put(file, List.of(attr("id", DataType.INTEGER)));
        }
        Map<String, List<StorageEntry>> listings = Map.of("s3://bucket/deep/", entries);
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        config.put("partition_detection", "hive");
        config.put("partition_sample_size", 1);

        // Compute the delegate's standalone planningBytes without overlay (all files widen f to KEYWORD).
        PartitionMetadata fullDelegateMeta = HivePartitionDetector.of(Map.of()).detect(entries, ignored -> {});
        assertEquals(DataType.KEYWORD, fullDelegateMeta.partitionColumns().get("f"));
        long delegateMetaBytes = fullDelegateMeta.planningBytes();
        long overlayMetaBytes = PartitionMetadata.estimatedValuedOverBytes(colCount, fileCount);

        ExternalSourceSpec spec = new ExternalSourceSpec(glob, config);
        CircuitBreaker wide = requestBreaker("1gb");
        AtomicInteger metadataReads = new AtomicInteger();
        ExternalSourceResolver resolver = planningResolver(schemas, listings, wide, metadataReads);
        EsqlExecutionInfo info = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ExternalPlanningReservation reservation = bindPlanning(resolver, info, wide);
        long baseline = wide.getUsed();

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolver.resolve(List.of(spec), null, null, Set.of(spec), Set.of(), null, true, future);
        ExternalSourceResolution resolution = future.actionGet();
        FileList listing = soleResolvedSource(resolution, glob).fileList();
        assertEquals(DataType.INTEGER, listing.partitionMetadata().partitionColumns().get("f"));
        assertTrue(
            "expected overlay type-mismatch warning: " + resolution.warnings(),
            resolution.warnings()
                .stream()
                .anyMatch(w -> w.contains("partition values outside the sampled paths do not fit the type the sample produced"))
        );

        long expectedMinPlanningBytes = listing.estimatedBytes() + delegateMetaBytes + overlayMetaBytes;
        assertThat(
            "overlay planningBytes must retain delegate partition arrays as well as overlay arrays",
            listing.planningBytes(),
            greaterThanOrEqualTo(expectedMinPlanningBytes)
        );
        long expectedCharge = ExternalSourceResolver.listingPlanningCharge(listing);
        assertEquals(baseline + expectedCharge, wide.getUsed());
        assertEquals(expectedCharge, reservation.queryHeld());

        // Set breaker above the walk's listing reservation but below walk + overlay pre-reservation.
        long walkFloor = (long) fileCount * FileList.LISTING_BYTES_PER_ENTRY;
        long narrowLimit = walkFloor + overlayMetaBytes - 1;
        CircuitBreaker narrow = requestBreaker(narrowLimit + "b");
        long tripBaseline = narrow.getUsed();
        AtomicInteger trippedReads = new AtomicInteger();
        ExternalSourceResolver tripped = planningResolver(schemas, listings, narrow, trippedReads);
        EsqlExecutionInfo trippedInfo = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ExternalPlanningReservation trippedReservation = bindPlanning(tripped, trippedInfo, narrow);
        PlainActionFuture<ExternalSourceResolution> trippedFuture = new PlainActionFuture<>();
        tripped.resolve(List.of(spec), null, null, Set.of(spec), Set.of(), null, true, trippedFuture);
        CircuitBreakingException broke = expectThrows(CircuitBreakingException.class, trippedFuture::actionGet);
        assertThat(broke.getMessage(), containsString(EsqlExecutionInfo.EXTERNAL_PLANNING_LABEL));
        assertTrue(
            "breaker must trip before valuedOver allocates inside withHiveSamplePartitionMetadata",
            Arrays.stream(broke.getStackTrace()).anyMatch(f -> f.getMethodName().equals("withHiveSamplePartitionMetadata"))
        );
        // FIRST_FILE_WINS may have launched at most one speculative anchor read during listing.
        assertThat(trippedReads.get(), lessThanOrEqualTo(1));
        trippedReservation.close();
        assertEquals(0L, trippedReservation.queryHeld());
        assertEquals(tripBaseline, narrow.getUsed());
    }

    /**
     * Strict multi-file has its own post-listing charge. A declared schema still reserves
     * {@link ExternalSourceResolver#listingPlanningCharge} before the anchor footer read, and a limit
     * under that charge trips with the ledger left at zero.
     */
    public void testStrictListingPlanningChargeMatchesFormulaAndTripsBeforeSchema() throws Exception {
        String glob = "s3://bucket/data/year=*/*.parquet";
        String file1 = "s3://bucket/data/year=2024/f1.parquet";
        String file2 = "s3://bucket/data/year=2025/f2.parquet";
        Map<String, List<DatasetField>> schemas = Map.of(
            file1,
            List.of(attr("id", DataType.INTEGER)),
            file2,
            List.of(attr("id", DataType.INTEGER))
        );
        Map<String, List<StorageEntry>> listings = Map.of("s3://bucket/data/", List.of(entry(file1, 100), entry(file2, 200)));
        DatasetMapping strict = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.FALSE, Map.of("id", new DatasetFieldMapping("integer", null)))
        );

        CircuitBreaker wide = requestBreaker("1gb");
        AtomicInteger metadataReads = new AtomicInteger();
        ExternalSourceResolver resolver = planningResolver(schemas, listings, wide, metadataReads);
        EsqlExecutionInfo info = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ExternalPlanningReservation reservation = bindPlanning(resolver, info, wide);
        long baseline = wide.getUsed();

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>()), null, Map.of(glob, strict), null, future);
        ExternalSourceResolution resolution = future.actionGet();
        FileList listing = soleResolvedSource(resolution, glob).fileList();
        assertThat(listing.planningBytes(), greaterThan(listing.estimatedBytes()));
        long expected = ExternalSourceResolver.listingPlanningCharge(listing);
        assertThat(expected, greaterThan(0L));
        assertEquals(baseline + expected, wide.getUsed());
        assertEquals(expected, reservation.queryHeld());
        assertThat(metadataReads.get(), greaterThan(0));

        long limit = expected - 1;
        CircuitBreaker narrow = requestBreaker(limit + "b");
        long tripBaseline = narrow.getUsed();
        AtomicInteger trippedReads = new AtomicInteger();
        ExternalSourceResolver tripped = planningResolver(schemas, listings, narrow, trippedReads);
        EsqlExecutionInfo trippedInfo = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ExternalPlanningReservation trippedReservation = bindPlanning(tripped, trippedInfo, narrow);
        PlainActionFuture<ExternalSourceResolution> trippedFuture = new PlainActionFuture<>();
        resolvePaths(tripped, List.of(glob), Map.of(glob, new HashMap<>()), null, Map.of(glob, strict), null, trippedFuture);
        CircuitBreakingException broke = expectThrows(CircuitBreakingException.class, trippedFuture::actionGet);
        assertThat(broke.getMessage(), containsString(EsqlExecutionInfo.EXTERNAL_PLANNING_LABEL));
        assertEquals(0, trippedReads.get());
        // The charge is no longer one atomic call: the walk reserves for the entries it retains AS it retains
        // them, which is what lets a listing this node cannot hold trip partway through rather than once it is
        // built. So a trip on the top-up leaves the walk's own reservation held - those entries really were in
        // heap - and closing the reservation is what returns them.
        assertThat(trippedReservation.queryHeld(), greaterThan(0L));
        trippedReservation.close();
        assertEquals(0L, trippedReservation.queryHeld());
        assertEquals(tripBaseline, narrow.getUsed());
    }

    /** One explicit file builds a schema map and still leaves the request breaker at baseline. */
    public void testSingleFileResolveDoesNotChargePlanningBytes() throws Exception {
        String file = "s3://bucket/data/f1.parquet";
        Map<String, List<DatasetField>> schemas = Map.of(file, List.of(attr("id", DataType.INTEGER)));
        CircuitBreaker breaker = requestBreaker("1gb");
        AtomicInteger metadataReads = new AtomicInteger();
        ExternalSourceResolver resolver = planningResolver(schemas, Map.of(), breaker, metadataReads);
        EsqlExecutionInfo info = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ExternalPlanningReservation reservation = bindPlanning(resolver, info, breaker);
        long baseline = breaker.getUsed();

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(file), Map.of(file, new HashMap<>()), future);
        ExternalSourceResolution resolution = future.actionGet();

        assertEquals(1, soleResolvedSource(resolution, file).fileList().fileCount());
        assertThat(metadataReads.get(), greaterThan(0));
        assertEquals(baseline, breaker.getUsed());
        assertEquals(0L, reservation.queryHeld());
    }

    /**
     * Detection on a Hive-shaped concrete key must not start charging listing bytes. The single-file
     * rail still skips {@code chargeListingPlanning}; partition columns come off the one path, not a listing.
     */
    public void testSingleFileHiveResolveDoesNotChargePlanningBytes() throws Exception {
        String file = "s3://bucket/data/year=2024/month=01/file.parquet";
        Map<String, List<DatasetField>> schemas = Map.of(file, List.of(attr("value", DataType.DOUBLE)));
        CircuitBreaker breaker = requestBreaker("1gb");
        AtomicInteger metadataReads = new AtomicInteger();
        ExternalSourceResolver resolver = planningResolver(schemas, Map.of(), breaker, metadataReads);
        EsqlExecutionInfo info = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ExternalPlanningReservation reservation = bindPlanning(resolver, info, breaker);
        long baseline = breaker.getUsed();

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(file), Map.of(file, new HashMap<>()), future);
        ExternalSourceResolution resolution = future.actionGet();

        assertEquals(Set.of("value", "year", "month"), columnNames(soleResolvedSource(resolution, file).metadata().schema()));
        assertThat(metadataReads.get(), greaterThan(0));
        assertEquals(baseline, breaker.getUsed());
        assertEquals(0L, reservation.queryHeld());
    }

    /**
     * A declared overlay on one file canonicalizes the shape. That resolve never took the per-file listing
     * credit, so a six-column shape must not open a queryHeld charge.
     */
    public void testSingleFileDeclaredOverlayDoesNotChargePlanningBytes() throws Exception {
        String file = "s3://bucket/data/f1.parquet";
        Map<String, List<DatasetField>> schemas = Map.of(
            file,
            List.of(
                attr("c0", DataType.INTEGER),
                attr("c1", DataType.INTEGER),
                attr("c2", DataType.INTEGER),
                attr("c3", DataType.INTEGER),
                attr("c4", DataType.INTEGER),
                attr("c5", DataType.INTEGER)
            )
        );
        DatasetMapping overlay = new DatasetMapping(
            new DatasetMapping.Mappings(
                DatasetMapping.Dynamic.TRUE,
                Map.of(
                    "c0",
                    new DatasetFieldMapping("integer", null),
                    "c1",
                    new DatasetFieldMapping("integer", null),
                    "c2",
                    new DatasetFieldMapping("integer", null),
                    "c3",
                    new DatasetFieldMapping("integer", null),
                    "c4",
                    new DatasetFieldMapping("integer", null),
                    "c5",
                    new DatasetFieldMapping("integer", null)
                )
            )
        );
        CircuitBreaker breaker = requestBreaker("1gb");
        AtomicInteger metadataReads = new AtomicInteger();
        ExternalSourceResolver resolver = planningResolver(schemas, Map.of(), breaker, metadataReads);
        EsqlExecutionInfo info = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ExternalPlanningReservation reservation = bindPlanning(resolver, info, breaker);
        long baseline = breaker.getUsed();

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(file), Map.of(file, new HashMap<>()), null, Map.of(file, overlay), null, future);
        future.actionGet();

        assertThat(metadataReads.get(), greaterThan(0));
        assertEquals(baseline, breaker.getUsed());
        assertEquals(0L, reservation.queryHeld());
    }

    /**
     * Reconcile gather holds each file's private attribute list until its completion drops that list.
     * The run stays open through the caller notification, so overlay and the next listing are still charged.
     * queryHeld stays at the listing credit when the unique shape fits, and close drops only the run.
     */
    public void testPrivateSchemaListsChargeTheGatherRunAndReleaseOnClose() throws Exception {
        String glob = "s3://bucket/data/year=*/*.parquet";
        String file1 = "s3://bucket/data/year=2024/f1.parquet";
        String file2 = "s3://bucket/data/year=2025/f2.parquet";
        Map<String, List<DatasetField>> schemas = Map.of(
            file1,
            List.of(attr("id", DataType.INTEGER)),
            file2,
            List.of(attr("id", DataType.INTEGER))
        );
        Map<String, List<StorageEntry>> listings = Map.of("s3://bucket/data/", List.of(entry(file1, 100), entry(file2, 200)));
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.UNION_BY_NAME));
        long oneList = SchemaInterner.privateListBytes(List.of(attr("id", DataType.INTEGER)));
        long bothLists = oneList * 2;

        CircuitBreaker wide = requestBreaker("1gb");
        AtomicInteger metadataReads = new AtomicInteger();
        ExternalSourceResolver resolver = planningResolver(schemas, listings, wide, metadataReads);
        EsqlExecutionInfo info = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ExternalPlanningReservation reservation = bindPlanning(resolver, info, wide);
        long baseline = wide.getUsed();
        ExternalPlanningReservation.Run[] openRun = new ExternalPlanningReservation.Run[1];
        long[] whileOpen = new long[3];
        resolver.schemaGatherRunProbe = run -> {
            if (run.held() == bothLists) {
                openRun[0] = run;
                whileOpen[0] = run.held();
                whileOpen[1] = reservation.queryHeld();
                whileOpen[2] = wide.getUsed();
            }
        };

        // Track the per-file results-array charges so assertions can remain exact.
        // resultsHeld[0] = charge after file1 resolves; resultsHeld[1] = total after both files.
        // schemaGatherRunProbe fires for file2's privateLists BEFORE file2's resultsRun charge, so
        // whileOpen[2] sees baseline + listingCredit + bothLists + resultsHeld[0].
        long[] resultsHeld = new long[2];
        int[] fileIdx = { 0 };
        resolver.gatherResultsRunProbe = run -> {
            if (fileIdx[0] < 2) {
                resultsHeld[fileIdx[0]++] = run.held();
            }
        };

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        long[] expectedHolder = new long[1];
        resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>(config)), ActionListener.wrap(resolution -> {
            // Still inside the gather completion. An earlier close would already have released the run.
            FileList listing = soleResolvedSource(resolution, glob).fileList();
            long expectedNow = ExternalSourceResolver.listingPlanningCharge(listing);
            expectedHolder[0] = expectedNow;
            assertNotNull(openRun[0]);
            assertEquals(bothLists, openRun[0].held());
            assertEquals(expectedNow, reservation.queryHeld());
            // Both the privateLists run and the results-array run are still open inside onResponse.
            assertEquals(baseline + expectedNow + bothLists + resultsHeld[1], wide.getUsed());
            future.onResponse(resolution);
        }, future::onFailure));
        ExternalSourceResolution resolution = future.actionGet();
        long expected = expectedHolder[0];
        FileList listing = soleResolvedSource(resolution, glob).fileList();
        assertEquals(expected, ExternalSourceResolver.listingPlanningCharge(listing));

        assertEquals(bothLists, whileOpen[0]);
        assertEquals(expected, whileOpen[1]);
        // schemaGatherRunProbe fires after file2's privateLists charge but before file2's resultsRun charge.
        assertEquals(baseline + expected + bothLists + resultsHeld[0], whileOpen[2]);
        assertEquals(0L, openRun[0].held());
        assertEquals(expected, reservation.queryHeld());
        assertEquals(baseline + expected, wide.getUsed());
        // After onCompletion both runs are released; the probed snapshot had bothLists + file1 results.
        assertEquals(bothLists + resultsHeld[0], whileOpen[2] - wide.getUsed());

        // Fits listing + file1's results charge + one private list; file2's private list trips.
        // (file1 resolves first, its resultsRun charge precedes file2's privateLists charge.)
        long limit = baseline + expected + resultsHeld[0] + oneList;
        CircuitBreaker narrow = requestBreaker(limit + "b");
        long tripBaseline = narrow.getUsed();
        assertEquals(baseline, tripBaseline);
        AtomicInteger trippedReads = new AtomicInteger();
        ExternalSourceResolver tripped = planningResolver(schemas, listings, narrow, trippedReads);
        EsqlExecutionInfo trippedInfo = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ExternalPlanningReservation trippedReservation = bindPlanning(tripped, trippedInfo, narrow);
        ExternalPlanningReservation.Run[] trippedRun = new ExternalPlanningReservation.Run[1];
        tripped.schemaGatherRunProbe = run -> trippedRun[0] = run;
        PlainActionFuture<ExternalSourceResolution> trippedFuture = new PlainActionFuture<>();
        long[] heldDuringFailure = new long[1];
        resolvePaths(tripped, List.of(glob), Map.of(glob, new HashMap<>(config)), ActionListener.wrap(trippedFuture::onResponse, e -> {
            // The failure notification runs before the gather completion releases the run.
            assertNotNull(trippedRun[0]);
            heldDuringFailure[0] = trippedRun[0].held();
            trippedFuture.onFailure(e);
        }));
        CircuitBreakingException broke = expectThrows(CircuitBreakingException.class, trippedFuture::actionGet);
        assertEquals(oneList, heldDuringFailure[0]);
        assertThat(broke.getMessage(), containsString(EsqlExecutionInfo.EXTERNAL_PLANNING_LABEL));
        assertNotNull(trippedRun[0]);
        assertEquals(0L, trippedRun[0].held());
        assertEquals(expected, trippedReservation.queryHeld());
        assertEquals(tripBaseline + expected, narrow.getUsed());
        assertThat(trippedReads.get(), greaterThan(0));
    }

    /**
     * {@code gatherPerFile} opens a results-array run and charges {@link ExternalSourceResolver#gatheredFileBytes} per resolved
     * file. The run is released in {@code onCompletion} after the results array is nulled out, so the charge is visible
     * on the breaker while the gather is in flight and absent afterwards.
     */
    public void testGatherResultsRunChargesAndReleasesOnCompletion() throws Exception {
        String glob = "s3://bucket/data/*.parquet";
        String file1 = "s3://bucket/data/f1.parquet";
        String file2 = "s3://bucket/data/f2.parquet";
        Map<String, List<DatasetField>> schemas = Map.of(
            file1,
            List.of(attr("id", DataType.INTEGER)),
            file2,
            List.of(attr("id", DataType.INTEGER))
        );
        Map<String, List<StorageEntry>> listings = Map.of("s3://bucket/data/", List.of(entry(file1, 100), entry(file2, 200)));
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.UNION_BY_NAME));

        CircuitBreaker breaker = requestBreaker("1gb");
        AtomicInteger metadataReads = new AtomicInteger();
        ExternalSourceResolver resolver = planningResolver(schemas, listings, breaker, metadataReads);
        EsqlExecutionInfo info = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ExternalPlanningReservation reservation = bindPlanning(resolver, info, breaker);
        long baseline = breaker.getUsed();

        // Probe fires per resolved file; track the peak (total) charge.
        ExternalPlanningReservation.Run[] capturedRun = new ExternalPlanningReservation.Run[1];
        long[] peakResultsHeld = new long[1];
        resolver.gatherResultsRunProbe = run -> {
            capturedRun[0] = run;
            peakResultsHeld[0] = run.held();
        };

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>(config)), future);
        future.actionGet();

        // Probe was invoked; each file's gatheredFileBytes was charged.
        assertNotNull(capturedRun[0]);
        assertThat(peakResultsHeld[0], greaterThan(0L));
        // After gather completion the results run is released — only the listing credit remains on the breaker.
        assertEquals(0L, capturedRun[0].held());
        assertThat(reservation.queryHeld(), greaterThan(0L));
        assertEquals(baseline + reservation.queryHeld(), breaker.getUsed());
    }

    /**
     * When the circuit breaker trips during the per-file private-schema-list charge (reconcile path), the results-array
     * run opened by {@code gatherPerFile} is also released in {@code onCompletion} even though it was never charged.
     * After completion only the listing credit remains on the breaker.
     *
     * <p>Note: in the UNION_BY_NAME reconcile path each file's {@code privateLists.charge} fires before
     * {@code resultsRun.charge}, so with a narrow limit the private-list charge is what triggers the
     * {@link CircuitBreakingException}. This test verifies that the results run is
     * still cleaned up correctly in that scenario.
     */
    public void testCBTripDuringReconcileGatherReleasesResultsRun() throws Exception {
        String glob = "s3://bucket/data/*.parquet";
        String file1 = "s3://bucket/data/f1.parquet";
        String file2 = "s3://bucket/data/f2.parquet";
        Map<String, List<DatasetField>> schemas = Map.of(
            file1,
            List.of(attr("id", DataType.INTEGER)),
            file2,
            List.of(attr("id", DataType.INTEGER))
        );
        Map<String, List<StorageEntry>> listings = Map.of("s3://bucket/data/", List.of(entry(file1, 100), entry(file2, 200)));
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.UNION_BY_NAME));

        // Use a wide breaker first to measure the listing credit for this glob.
        CircuitBreaker wide = requestBreaker("1gb");
        AtomicInteger wideReads = new AtomicInteger();
        ExternalSourceResolver wideResolver = planningResolver(schemas, listings, wide, wideReads);
        EsqlExecutionInfo wideInfo = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ExternalPlanningReservation wideReservation = bindPlanning(wideResolver, wideInfo, wide);
        long wideBaseline = wide.getUsed();
        PlainActionFuture<ExternalSourceResolution> wideFuture = new PlainActionFuture<>();
        resolvePaths(wideResolver, List.of(glob), Map.of(glob, new HashMap<>(config)), wideFuture);
        wideFuture.actionGet();
        long listingCredit = wideReservation.queryHeld();
        assertThat(listingCredit, greaterThan(0L));

        // Cap the narrow breaker to admit exactly the listing credit but no results-array charge.
        CircuitBreaker narrow = requestBreaker((wideBaseline + listingCredit) + "b");
        long narrowBaseline = narrow.getUsed();
        assertEquals(wideBaseline, narrowBaseline);
        AtomicInteger narrowReads = new AtomicInteger();
        ExternalSourceResolver narrowResolver = planningResolver(schemas, listings, narrow, narrowReads);
        EsqlExecutionInfo narrowInfo = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ExternalPlanningReservation narrowReservation = bindPlanning(narrowResolver, narrowInfo, narrow);

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(narrowResolver, List.of(glob), Map.of(glob, new HashMap<>(config)), future);
        CircuitBreakingException cbe = expectThrows(CircuitBreakingException.class, future::actionGet);
        assertThat(cbe.getMessage(), containsString(EsqlExecutionInfo.EXTERNAL_PLANNING_LABEL));

        // At least one file was read before the trip (charge happens after the read returns).
        assertThat(narrowReads.get(), greaterThan(0));

        // The results run is released in onCompletion: only the listing credit remains on the breaker.
        assertEquals(listingCredit, narrowReservation.queryHeld());
        assertEquals(narrowBaseline + listingCredit, narrow.getUsed());
    }

    /**
     * Each gathered file holds a shallow copy of the query config: the copy's entries are per file, but the setting
     * strings are the query's own and shared by every file. The charge therefore depends on the number of settings,
     * not on the length of their values.
     */
    public void testGatheredFileBytesChargesConfigByShapeOnly() {
        String location = "s3://bucket/data/f0.parquet";
        List<DatasetField> schema = List.of(attr("c0", DataType.INTEGER));
        Map<String, Object> shortConfig = Map.of("endpoint", "e", "region", "r");
        Map<String, Object> longConfig = Map.of("endpoint", "https://" + "e".repeat(500), "region", "r".repeat(500));
        SourceMetadata shortMeta = new SimpleSourceMetadata(schema, "parquet", location, null, null, null, shortConfig);
        SourceMetadata longMeta = new SimpleSourceMetadata(schema, "parquet", location, null, null, null, longConfig);
        SourceMetadata noConfig = new SimpleSourceMetadata(schema, "parquet", location, null, null, null, null);

        assertEquals(ExternalSourceResolver.gatheredFileBytes(shortMeta, true), ExternalSourceResolver.gatheredFileBytes(longMeta, true));
        assertEquals(
            ExternalSourceResolver.gatheredFileBytes(noConfig, true) + HeapEstimates.mapShapeBytes(shortConfig),
            ExternalSourceResolver.gatheredFileBytes(shortMeta, true)
        );
    }

    /** The retained per-file schema is charged by its column names, not only by its column count. */
    public void testGatheredFileBytesChargesColumnNames() {
        String location = "s3://bucket/data/f0.ndjson";
        SourceMetadata shortNamed = new SimpleSourceMetadata(
            List.of(attr("a", DataType.INTEGER)),
            "ndjson",
            location,
            null,
            null,
            null,
            null
        );
        String longName = "a.".repeat(1_000);
        SourceMetadata longNamed = new SimpleSourceMetadata(
            List.of(attr(longName, DataType.INTEGER)),
            "ndjson",
            location,
            null,
            null,
            null,
            null
        );

        assertEquals(
            2L * (longName.length() - 1),
            ExternalSourceResolver.gatheredFileBytes(longNamed, true) - ExternalSourceResolver.gatheredFileBytes(shortNamed, true)
        );
        // The reconcile path charges the schema on its own run, so the results run must not charge it twice.
        assertEquals(
            ExternalSourceResolver.gatheredFileBytes(shortNamed, false),
            ExternalSourceResolver.gatheredFileBytes(longNamed, false)
        );
    }

    /**
     * The FIRST_FILE_WINS stats gather keeps every file's own schema list in the results array until it completes,
     * with no interner and no private-list run. Each file's column statistics are folded away and only a slim record
     * is kept, so each file's charge covers at least its shell, location and private schema list, and the run is
     * released once the gather completes.
     */
    public void testStatsGatherChargesPerFileSchemaList() throws Exception {
        int columns = 20;
        StatsGatherFixture fixture = statsGatherFixture(3, columns);
        CircuitBreaker breaker = requestBreaker("1gb");
        AtomicInteger metadataReads = new AtomicInteger();
        ExternalSourceResolver resolver = planningResolver(fixture.reader(metadataReads), fixture.schemas(), fixture.listings(), breaker);
        EsqlExecutionInfo info = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ExternalPlanningReservation reservation = bindPlanning(resolver, info, breaker);
        long baseline = breaker.getUsed();

        ExternalPlanningReservation.Run[] capturedRun = new ExternalPlanningReservation.Run[1];
        List<Long> held = new ArrayList<>();
        resolver.gatherResultsRunProbe = run -> {
            capturedRun[0] = run;
            held.add(run.held());
        };

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(StatsGatherFixture.GLOB), Map.of(StatsGatherFixture.GLOB, fixture.config()), future);
        future.actionGet();

        assertEquals(3, held.size());
        // Every fixture path has the same length, so the shell and location weigh the same for each file.
        long perFileFloor = 64L + HeapEstimates.stringBytes(fixture.paths().get(0)) + SchemaInterner.privateListBytes(
            fixture.schemas().get(fixture.paths().get(0))
        );
        long previous = 0L;
        for (long total : held) {
            assertThat(total - previous, greaterThanOrEqualTo(perFileFloor));
            previous = total;
        }
        assertEquals(0L, capturedRun[0].held());
        assertEquals(baseline + reservation.queryHeld(), breaker.getUsed());
    }

    /**
     * A breaker that admits one gathered file but not the next stops the FIRST_FILE_WINS stats gather: the remaining
     * footers are not read, the resolve fails with a {@link CircuitBreakingException} (429), and the results run and
     * planning reservation are released.
     */
    public void testStatsGatherTripsBreakerAndFailsWith429() throws Exception {
        assertStatsGatherTripsBreakerAndFailsWith429(null, null);
    }

    /**
     * Same as {@link #testStatsGatherTripsBreakerAndFailsWith429} with the schema cache enabled, the
     * production default: the gather goes through {@code readAndAggregateAllFileStatsWithCache} and stores
     * cache-backed metadata. Each resolver gets its own cold cache so the narrow run reads the same footers.
     */
    public void testStatsGatherTripsBreakerAndFailsWith429WithCache() throws Exception {
        try (
            ExternalSourceCacheService wideCache = new ExternalSourceCacheService(cacheEnabledSettings());
            ExternalSourceCacheService narrowCache = new ExternalSourceCacheService(cacheEnabledSettings())
        ) {
            assertStatsGatherTripsBreakerAndFailsWith429(wideCache, narrowCache);
        }
    }

    private void assertStatsGatherTripsBreakerAndFailsWith429(
        @Nullable ExternalSourceCacheService wideCache,
        @Nullable ExternalSourceCacheService narrowCache
    ) throws Exception {
        int files = 4;
        StatsGatherFixture fixture = statsGatherFixture(files, 20);

        // Measure breaker usage right after the first gathered file is charged.
        CircuitBreaker wide = requestBreaker("1gb");
        AtomicInteger wideReads = new AtomicInteger();
        ExternalSourceResolver wideResolver = planningResolver(
            fixture.reader(wideReads),
            fixture.schemas(),
            fixture.listings(),
            wide,
            wideCache
        );
        EsqlExecutionInfo wideInfo = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        bindPlanning(wideResolver, wideInfo, wide);
        long wideBaseline = wide.getUsed();
        List<Long> usedAtProbe = new ArrayList<>();
        wideResolver.gatherResultsRunProbe = run -> usedAtProbe.add(wide.getUsed());
        PlainActionFuture<ExternalSourceResolution> wideFuture = new PlainActionFuture<>();
        resolvePaths(wideResolver, List.of(StatsGatherFixture.GLOB), Map.of(StatsGatherFixture.GLOB, fixture.config()), wideFuture);
        ExternalSourceResolution wideResolution = wideFuture.actionGet();
        assertEquals(files, usedAtProbe.size());
        if (wideCache != null) {
            // Guards against the cacheable variant silently taking the uncached path.
            assertEquals((long) files, ((Number) wideCache.usageStats().get("schema_cache.count")).longValue());
        }
        assertNull(
            soleResolvedSource(wideResolution, StatsGatherFixture.GLOB).metadata()
                .sourceMetadata()
                .get(SourceStatisticsSerializer.STATS_PARTIAL)
        );
        long fullRowCount = fixture.rowCounts().values().stream().mapToLong(Long::longValue).sum();
        assertEquals(
            fullRowCount,
            ((Number) soleResolvedSource(wideResolution, StatsGatherFixture.GLOB).metadata()
                .sourceMetadata()
                .get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue()
        );

        CircuitBreaker narrow = requestBreaker(usedAtProbe.get(0) + "b");
        assertEquals(wideBaseline, narrow.getUsed());
        AtomicInteger narrowReads = new AtomicInteger();
        ExternalSourceResolver narrowResolver = planningResolver(
            fixture.reader(narrowReads),
            fixture.schemas(),
            fixture.listings(),
            narrow,
            narrowCache
        );
        EsqlExecutionInfo narrowInfo = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ExternalPlanningReservation narrowReservation = bindPlanning(narrowResolver, narrowInfo, narrow);
        int[] charged = { 0 };
        ExternalPlanningReservation.Run[] capturedRun = new ExternalPlanningReservation.Run[1];
        narrowResolver.gatherResultsRunProbe = run -> {
            capturedRun[0] = run;
            charged[0]++;
        };

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(narrowResolver, List.of(StatsGatherFixture.GLOB), Map.of(StatsGatherFixture.GLOB, fixture.config()), future);
        CircuitBreakingException cbe = expectThrows(CircuitBreakingException.class, future::actionGet);
        assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(cbe));
        assertThat(cbe.getMessage(), containsString(EsqlExecutionInfo.EXTERNAL_PLANNING_LABEL));

        assertEquals(1, charged[0]);
        // The gather is sequential here (direct executor): the file that tripped is read but never charged, and every
        // later file is drained without a read, so exactly (files - 2) reads are saved against the full gather.
        assertEquals(files - 2, wideReads.get() - narrowReads.get());
        assertNotNull(capturedRun[0]);
        assertEquals(0L, capturedRun[0].held());
        assertEquals(narrowReservation.queryHeld() + wideBaseline, narrow.getUsed());
    }

    /**
     * A {@link CircuitBreakingException} thrown from a non-anchor file's {@code metadata()} on the FIRST_FILE_WINS
     * stats gather fails the resolve with a 429. The gather must not degrade to partial stats, and later files are
     * not read. The factory loop wraps the trip in an {@link IllegalArgumentException}, so the gather has to unwrap
     * it the same way {@code mapResolveFailure} does.
     */
    public void testStatsGatherNonAnchorMetadataBreakerTripFailsWith429() throws Exception {
        assertStatsGatherNonAnchorMetadataBreakerTripFailsWith429(null);
    }

    /**
     * Same as {@link #testStatsGatherNonAnchorMetadataBreakerTripFailsWith429} on the cached gather handler.
     */
    public void testStatsGatherNonAnchorMetadataBreakerTripFailsWith429WithCache() throws Exception {
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(cacheEnabledSettings())) {
            assertStatsGatherNonAnchorMetadataBreakerTripFailsWith429(cache);
        }
    }

    private void assertStatsGatherNonAnchorMetadataBreakerTripFailsWith429(@Nullable ExternalSourceCacheService cache) throws Exception {
        int files = 4;
        StatsGatherFixture fixture = statsGatherFixture(files, 4);
        String tripPath = fixture.paths().get(1);
        List<String> unread = fixture.paths().subList(2, files);
        List<String> readPaths = new ArrayList<>();
        CircuitBreakingException trip = new CircuitBreakingException("over limit", 100, 50, CircuitBreaker.Durability.TRANSIENT);
        StubFormatReaderWithStats reader = new StubFormatReaderWithStats(fixture.schemas(), fixture.rowCounts()) {
            @Override
            public SourceMetadata metadata(StorageObject object) {
                String path = object.path().toString();
                readPaths.add(path);
                if (path.equals(tripPath)) {
                    throw trip;
                }
                return super.metadata(object);
            }
        };

        CircuitBreaker breaker = requestBreaker("1gb");
        ExternalSourceResolver resolver = planningResolver(reader, fixture.schemas(), fixture.listings(), breaker, cache);
        EsqlExecutionInfo info = new EsqlExecutionInfo(Predicates.always(), EsqlExecutionInfo.IncludeExecutionMetadata.NEVER);
        ExternalPlanningReservation reservation = bindPlanning(resolver, info, breaker);
        long baseline = breaker.getUsed();
        ExternalPlanningReservation.Run[] capturedRun = new ExternalPlanningReservation.Run[1];
        resolver.gatherResultsRunProbe = run -> capturedRun[0] = run;

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(StatsGatherFixture.GLOB), Map.of(StatsGatherFixture.GLOB, fixture.config()), future);
        CircuitBreakingException cbe = expectThrows(CircuitBreakingException.class, future::actionGet);
        assertEquals(RestStatus.TOO_MANY_REQUESTS, ExceptionsHelper.status(cbe));
        assertThat(cbe.getMessage(), containsString("over limit"));

        assertThat(readPaths, hasItem(fixture.paths().get(0)));
        assertThat(readPaths, hasItem(tripPath));
        for (String path : unread) {
            assertThat("later files must not be read after the non-anchor trip", readPaths, not(hasItem(path)));
        }
        assertNotNull(capturedRun[0]);
        assertEquals(0L, capturedRun[0].held());
        assertEquals(reservation.queryHeld() + baseline, breaker.getUsed());
    }

    /** A FIRST_FILE_WINS glob whose files all share a wide schema and report row-count statistics. */
    private record StatsGatherFixture(Map<String, List<DatasetField>> schemas, Map<String, Long> rowCounts, List<String> paths) {
        static final String GLOB = "s3://bucket/data/*.parquet";

        Map<String, List<StorageEntry>> listings() {
            List<StorageEntry> entries = new ArrayList<>();
            for (String path : paths) {
                entries.add(entry(path, 100));
            }
            return Map.of("s3://bucket/data/", entries);
        }

        Map<String, Object> config() {
            return new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        }

        StubFormatReaderWithStats reader(AtomicInteger metadataReads) {
            return new StubFormatReaderWithStats(schemas, rowCounts, metadataReads);
        }
    }

    private static StatsGatherFixture statsGatherFixture(int files, int columns) {
        List<DatasetField> schema = new ArrayList<>(columns);
        for (int c = 0; c < columns; c++) {
            schema.add(attr("c" + c, DataType.INTEGER));
        }
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        Map<String, Long> rowCounts = new HashMap<>();
        List<String> paths = new ArrayList<>();
        for (int f = 0; f < files; f++) {
            String path = "s3://bucket/data/f" + f + ".parquet";
            schemas.put(path, schema);
            rowCounts.put(path, 10L + f);
            paths.add(path);
        }
        return new StatsGatherFixture(schemas, rowCounts, paths);
    }

    private static ExternalPlanningReservation bindPlanning(
        ExternalSourceResolver resolver,
        EsqlExecutionInfo info,
        CircuitBreaker breaker
    ) {
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(breaker);
        info.externalPlanning(reservation);
        resolver.planning(reservation);
        return reservation;
    }

    private ExternalSourceResolver planningResolver(
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, List<StorageEntry>> listingsByPrefix,
        CircuitBreaker breaker,
        AtomicInteger metadataReads
    ) {
        StubFormatReader formatReader = new StubFormatReader(schemasByPath) {
            @Override
            public SourceMetadata metadata(StorageObject object) {
                metadataReads.incrementAndGet();
                return super.metadata(object);
            }
        };
        return planningResolver(formatReader, schemasByPath, listingsByPrefix, breaker);
    }

    private ExternalSourceResolver planningResolver(
        FormatReader formatReader,
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, List<StorageEntry>> listingsByPrefix,
        CircuitBreaker breaker
    ) {
        return planningResolver(formatReader, schemasByPath, listingsByPrefix, breaker, null);
    }

    private ExternalSourceResolver planningResolver(
        FormatReader formatReader,
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, List<StorageEntry>> listingsByPrefix,
        CircuitBreaker breaker,
        @Nullable ExternalSourceCacheService cacheService
    ) {
        BlockFactory factory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
        StubStorageProvider storageProvider = new StubStorageProvider(listingsByPrefix, schemasByPath);
        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of("parquet", ".parquet"));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", stubStorageProviderFactory(storageProvider));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of("parquet", (s, bf) -> formatReader);
            }
        };
        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceCapabilities capabilities = DataSourceCapabilities.build(plugins);
        DataSourceModule module = new DataSourceModule(
            plugins,
            capabilities,
            Settings.EMPTY,
            factory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false
        );
        return new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module, Settings.EMPTY, cacheService);
    }

    private static CircuitBreaker requestBreaker(String limit) {
        Settings settings = Settings.builder()
            .put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_LIMIT_SETTING.getKey(), limit)
            .put(HierarchyCircuitBreakerService.USE_REAL_MEMORY_USAGE_SETTING.getKey(), false)
            .build();
        ClusterSettings clusterSettings = new ClusterSettings(settings, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        return new HierarchyCircuitBreakerService(CircuitBreakerMetrics.NOOP, settings, List.of(), clusterSettings).getBreaker(
            CircuitBreaker.REQUEST
        );
    }

    private ExternalSourceResolver createResolver(
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, List<StorageEntry>> listingsByPrefix
    ) {
        StubFormatReader formatReader = new StubFormatReader(schemasByPath);
        StubStorageProvider storageProvider = new StubStorageProvider(listingsByPrefix, schemasByPath);

        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of("parquet", ".parquet"));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", stubStorageProviderFactory(storageProvider));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of("parquet", (s, bf) -> formatReader);
            }

            /**
             * A gzip codec, so the fixture models a real cluster (the gzip data-source plugin ships and is
             * installed by default). Without it {@code .gz} is not a registered compression suffix here, and the
             * resolver correctly reports {@code .gz} itself as the unknown extension rather than the
             * {@code .log.gz} pair — a different, equally correct message that would leave the compound-name
             * diagnosis unexercised.
             */
            @Override
            public List<DecompressionCodec> decompressionCodecs(Settings settings) {
                return List.of(new DecompressionCodec() {
                    @Override
                    public String name() {
                        return "gzip";
                    }

                    @Override
                    public List<String> extensions() {
                        return List.of(".gz");
                    }

                    @Override
                    public InputStream decompress(InputStream raw) {
                        return raw;
                    }
                });
            }
        };

        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceCapabilities capabilities = DataSourceCapabilities.build(plugins);
        DataSourceModule module = new DataSourceModule(
            plugins,
            capabilities,
            Settings.EMPTY,
            blockFactory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false
        );

        return new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module);
    }

    /**
     * Like {@link #createResolver} but registers both csv and parquet so a mixed comma list implies two
     * formats rather than treating {@code .csv} as unreadable.
     */
    private ExternalSourceResolver createCsvAndParquetResolver(
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, List<StorageEntry>> listingsByPrefix
    ) {
        StubFormatReader parquetReader = new StubFormatReader(schemasByPath) {
            @Override
            public String formatName() {
                return "parquet";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".parquet");
            }

            @Override
            public boolean supportsWholeFileCompression() {
                return false;
            }
        };
        StubFormatReader csvReader = new StubFormatReader(schemasByPath) {
            @Override
            public String formatName() {
                return "csv";
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(".csv");
            }

            @Override
            public boolean supportsWholeFileCompression() {
                return true;
            }
        };
        StubStorageProvider storageProvider = new StubStorageProvider(listingsByPrefix, schemasByPath);
        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of("parquet", ".parquet"), FormatSpec.of("csv", ".csv"));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", stubStorageProviderFactory(storageProvider));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of("parquet", (s, bf) -> parquetReader, "csv", (s, bf) -> csvReader);
            }
        };
        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceCapabilities capabilities = DataSourceCapabilities.build(plugins);
        DataSourceModule module = new DataSourceModule(
            plugins,
            capabilities,
            Settings.EMPTY,
            blockFactory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false
        );
        return new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module);
    }

    /**
     * Builds a {@link StorageProviderFactory} that claims every configuration key as consumed.
     * Used by tests that don't care about validation but do thread per-query config through;
     * without this, FileSourceFactory's coordinator validation would reject keys like
     * {@code access_key} that the stub doesn't actually parse.
     */
    private static StorageProviderFactory stubStorageProviderFactory(StorageProvider provider) {
        return new StorageProviderFactory() {
            @Override
            public StorageProvider create(Settings settings) {
                return provider;
            }

            @Override
            public Configured<StorageProvider> createTrackingConsumedKeys(Settings settings, Map<String, Object> config) {
                if (config == null || config.isEmpty()) {
                    return Configured.empty(provider);
                }
                // A storage provider identifies itself by the settings that name the store it reads, never by
                // the coordinator's. Claiming every key here put schema_resolution and file_sort_by into the
                // storage identity and fragmented the listing cache, which no real configuration can do.
                return new Configured<>(
                    provider,
                    Set.copyOf(config.keySet()),
                    Configured.identityOf(config, Set.of("endpoint", "region")),
                    ""
                );
            }
        };
    }

    /**
     * Builds a resolver wired with an {@code isCancelled} supplier and a format reader that counts footer
     * reads, so cancellation behavior can be observed end-to-end. Runs on the DIRECT executor so reads are
     * sequential and deterministic.
     */
    private ExternalSourceResolver createResolverWithCancellation(
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, List<StorageEntry>> listingsByPrefix,
        BooleanSupplier isCancelled,
        AtomicInteger readCounter
    ) {
        NoConfigFormatReader formatReader = new NoConfigFormatReader() {
            @Override
            public RowPositionStrategy rowPositionStrategy() {
                return PassThroughRowPositionStrategy.INSTANCE;
            }

            @Override
            public SourceMetadata metadata(StorageObject object) {
                readCounter.incrementAndGet();
                String path = object.path().toString();
                List<DatasetField> schema = schemasByPath.get(path);
                if (schema == null) {
                    throw new IllegalArgumentException("No schema configured for path: " + path);
                }
                return new StubSourceMetadata(path, schema);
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
            public void close() {}
        };
        StubStorageProvider storageProvider = new StubStorageProvider(listingsByPrefix, schemasByPath);

        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of("parquet", ".parquet"));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", stubStorageProviderFactory(storageProvider));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of("parquet", (s, bf) -> formatReader);
            }
        };

        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceCapabilities capabilities = DataSourceCapabilities.build(plugins);
        DataSourceModule module = new DataSourceModule(
            plugins,
            capabilities,
            Settings.EMPTY,
            blockFactory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false
        );

        return new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module, Settings.EMPTY, null, isCancelled);
    }

    /**
     * Builds a resolver for a source of the given {@code formatName}/{@code extension} whose format reader throws
     * {@code failure.get()} from {@code metadata(...)}, modelling a storage read that failed after its retries were
     * exhausted (e.g. permit exhaustion surfacing as a 503-class {@link ExternalUnavailableException}). Runs on the
     * DIRECT executor so the resolve completes synchronously. A non-null {@code cacheService} exercises the cacheable
     * path, where the failure is re-thrown wrapped in an {@link java.util.concurrent.ExecutionException} by the cache
     * loader.
     */
    private ExternalSourceResolver createResolverWithFailingMetadata(
        String formatName,
        String extension,
        Map<String, List<DatasetField>> schemasByPath,
        Supplier<? extends Exception> failure,
        @Nullable ExternalSourceCacheService cacheService
    ) {
        return createResolverWithFailingMetadata(formatName, extension, schemasByPath, Map.of(), failure, cacheService);
    }

    private ExternalSourceResolver createResolverWithFailingMetadata(
        String formatName,
        String extension,
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, List<StorageEntry>> listingsByPrefix,
        Supplier<? extends Exception> failure,
        @Nullable ExternalSourceCacheService cacheService
    ) {
        NoConfigFormatReader formatReader = new NoConfigFormatReader() {
            @Override
            public RowPositionStrategy rowPositionStrategy() {
                return PassThroughRowPositionStrategy.INSTANCE;
            }

            // Declares IOException so a suite can inject the checked storage/reader failure that the real
            // readers raise (the failure FileSourceFactory types as client-caused), not only unchecked ones.
            @Override
            public SourceMetadata metadata(StorageObject object) throws IOException {
                Exception e = failure.get();
                if (e instanceof IOException io) {
                    throw io;
                }
                throw (RuntimeException) e;
            }

            @Override
            public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
                throw new UnsupportedOperationException();
            }

            @Override
            public String formatName() {
                return formatName;
            }

            @Override
            public List<String> fileExtensions() {
                return List.of(extension);
            }

            @Override
            public void close() {}
        };
        StubStorageProvider storageProvider = new StubStorageProvider(listingsByPrefix, schemasByPath);

        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of(formatName, extension));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", stubStorageProviderFactory(storageProvider));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of(formatName, (s, bf) -> formatReader);
            }
        };

        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceCapabilities capabilities = DataSourceCapabilities.build(plugins);
        DataSourceModule module = new DataSourceModule(
            plugins,
            capabilities,
            Settings.EMPTY,
            blockFactory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false
        );

        return new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module, Settings.EMPTY, cacheService);
    }

    /**
     * Builds a cacheable resolver whose format reader returns per-file row-count statistics, counts footer reads,
     * and on the {@code failOnRead}-th read flips {@code cancelled} to {@code true} before throwing — modelling a
     * footer read that aborts because the originating query was cancelled mid-flight. The resolver's cancellation
     * supplier is wired to {@code cancelled}, so the partial-stats fallback can re-observe the cancellation.
     */
    private ExternalSourceResolver createCachedResolverFailingMidRead(
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, Long> rowCountsByPath,
        Map<String, List<StorageEntry>> listingsByPrefix,
        ExternalSourceCacheService cacheService,
        AtomicBoolean cancelled,
        AtomicInteger readCounter,
        String failOnPathSuffix
    ) {
        NoConfigFormatReader formatReader = new NoConfigFormatReader() {
            @Override
            public RowPositionStrategy rowPositionStrategy() {
                return PassThroughRowPositionStrategy.INSTANCE;
            }

            @Override
            public SourceMetadata metadata(StorageObject object) {
                readCounter.incrementAndGet();
                if (object.path().toString().endsWith(failOnPathSuffix)) {
                    cancelled.set(true);
                    throw new IllegalStateException("footer read failed after cancellation");
                }
                String path = object.path().toString();
                List<DatasetField> schema = schemasByPath.get(path);
                if (schema == null) {
                    throw new IllegalArgumentException("No schema configured for path: " + path);
                }
                Long rowCount = rowCountsByPath.get(path);
                return new SourceMetadata() {
                    @Override
                    public List<DatasetField> schema() {
                        return schema;
                    }

                    @Override
                    public String sourceType() {
                        return "parquet";
                    }

                    @Override
                    public String location() {
                        return path;
                    }

                    @Override
                    public Optional<SourceStatistics> statistics() {
                        if (rowCount == null) {
                            return Optional.empty();
                        }
                        return Optional.of(new SourceStatistics() {
                            @Override
                            public OptionalLong rowCount() {
                                return OptionalLong.of(rowCount);
                            }

                            @Override
                            public OptionalLong sizeInBytes() {
                                return OptionalLong.empty();
                            }
                        });
                    }
                };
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
            public void close() {}
        };
        StubStorageProvider storageProvider = new StubStorageProvider(listingsByPrefix, schemasByPath);

        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of("parquet", ".parquet"));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", stubStorageProviderFactory(storageProvider));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of("parquet", (s, bf) -> formatReader);
            }
        };

        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceCapabilities capabilities = DataSourceCapabilities.build(plugins);
        DataSourceModule module = new DataSourceModule(
            plugins,
            capabilities,
            Settings.EMPTY,
            blockFactory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false
        );

        return new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module, Settings.EMPTY, cacheService, cancelled::get);
    }

    private ExternalSourceResolver createResolverWithCache(
        StorageProvider storageProvider,
        Map<String, List<DatasetField>> schemasByPath,
        ExternalSourceCacheService cacheService
    ) {
        return createResolverWithReader(storageProvider, new StubFormatReader(schemasByPath), cacheService);
    }

    private ExternalSourceResolver createResolverWithReader(
        StorageProvider storageProvider,
        FormatReader formatReader,
        ExternalSourceCacheService cacheService
    ) {
        return createResolverWithReader(storageProvider, formatReader, cacheService, Settings.EMPTY);
    }

    private ExternalSourceResolver createResolverWithReader(
        StorageProvider storageProvider,
        FormatReader formatReader,
        ExternalSourceCacheService cacheService,
        Settings settings
    ) {
        return createResolverWithReader(storageProvider, formatReader, cacheService, settings, null);
    }

    private ExternalSourceResolver createResolverWithReader(
        StorageProvider storageProvider,
        FormatReader formatReader,
        ExternalSourceCacheService cacheService,
        Settings settings,
        @Nullable MeterRegistry meterRegistry
    ) {
        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of("parquet", ".parquet"));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", stubStorageProviderFactory(storageProvider));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of("parquet", (s, bf) -> formatReader);
            }
        };

        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceCapabilities capabilities = DataSourceCapabilities.build(plugins);
        DataSourceModule module = new DataSourceModule(
            plugins,
            capabilities,
            settings,
            blockFactory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false,
            null,
            null,
            null,
            meterRegistry
        );

        return new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module, settings, cacheService);
    }

    // ===== FIRST_FILE_WINS anchor read overlapping the listing =====

    /**
     * Phase 1 of a FIRST_FILE_WINS sample starts the anchor read on page 1 of a three-page listing whose first page
     * leads with Spark litter. The listing then names the same anchor, which adopts the read in flight: the anchor is
     * read once and the schema is unchanged. Both the cacheable and the uncached rail.
     */
    public void testFirstFileWinsAnchorReadStartsBeforeListingCompletes() throws Exception {
        for (boolean cacheable : new boolean[] { false, true }) {
            AnchorReadFixture fixture = new AnchorReadFixture(Set.of());
            fixture.metadataNotice = "adopted anchor notice";
            try (ExternalSourceCacheService cache = cacheable ? new ExternalSourceCacheService(cacheEnabledSettings()) : null) {
                PlainActionFuture<ExternalSourceResolution> future = fixture.resolve(cache);
                assertThat(fixture.events.indexOf("read:" + AnchorReadFixture.ANCHOR), lessThan(fixture.events.indexOf("page:2")));
                assertTrue(fixture.events.contains("list:end"));
                assertFalse("adopted while the read is still in flight", future.isDone());

                fixture.release(AnchorReadFixture.ANCHOR, null);
                ExternalSourceResolution resolution = future.actionGet(10, TimeUnit.SECONDS);
                assertThat(resolution.warnings(), hasItem(fixture.metadataNotice));
                ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolution, GLOB);
                assertEquals(AnchorReadFixture.ANCHOR, resolved.fileList().path(0).toString());
                assertEquals(AnchorReadFixture.SCHEMA, resolved.metadata().schema());
                assertEquals("rail cacheable=" + cacheable, Map.of(AnchorReadFixture.ANCHOR, 1), fixture.reads);
            }
        }
    }

    /**
     * The adopted read's failure is the resolve's failure, as when the anchor is read after the listing. (A later read of
     * the anchor is {@code resolveWithFactory} falling through to the next claiming factory, as without the overlap.)
     */
    public void testFirstFileWinsAdoptedAnchorReadFailureFailsTheResolve() {
        IllegalStateException unreadable = new IllegalStateException("anchor unreadable");
        AnchorReadFixture control = new AnchorReadFixture(null);
        control.failReadsWith(unreadable);
        expectThrows(Exception.class, () -> control.resolve(null).actionGet(10, TimeUnit.SECONDS));

        AnchorReadFixture fixture = new AnchorReadFixture(Set.of());
        PlainActionFuture<ExternalSourceResolution> future = fixture.resolve(null);
        fixture.release(AnchorReadFixture.ANCHOR, unreadable);
        Exception e = expectThrows(Exception.class, () -> future.actionGet(10, TimeUnit.SECONDS));
        assertThat(ExceptionsHelper.stackTrace(e), containsString("anchor unreadable"));
        assertThat(fixture.events.indexOf("read:" + AnchorReadFixture.ANCHOR), lessThan(fixture.events.indexOf("list:end")));
        assertEquals("read as often as after the listing: once per claiming factory", control.reads, fixture.reads);
    }

    public void testFirstFileWinsSinglePermitFallsBackAfterListingCloses() {
        AnchorReadFixture fixture = new AnchorReadFixture(Set.of());
        fixture.singlePermit = true;
        var future = fixture.resolve(null);
        assertEquals(AnchorReadFixture.SCHEMA, soleResolvedSource(future.actionGet(10, TimeUnit.SECONDS), GLOB).metadata().schema());
        String read = "read:" + AnchorReadFixture.ANCHOR;
        assertThat(fixture.events.indexOf(read), lessThan(fixture.events.indexOf("list:closed")));
        assertThat(fixture.events.lastIndexOf(read), greaterThan(fixture.events.indexOf("list:closed")));
        assertEquals(Map.of(AnchorReadFixture.ANCHOR, 2), fixture.reads);
    }

    public void testFirstFileWinsFailedListingAbortsTheActiveGet() {
        AnchorReadFixture fixture = new AnchorReadFixture(Set.of());
        fixture.failOnPage = 2;
        fixture.cancellableGet = true;
        var future = fixture.resolve(null);
        Exception e = expectThrows(Exception.class, () -> future.actionGet(10, TimeUnit.SECONDS));
        assertThat(ExceptionsHelper.stackTrace(e), containsString("page 2 unavailable"));
        assertEquals(1, fixture.abortedGets.get());
    }

    /** A listing failure drains the abandoned read and prevents it from publishing a schema cache entry. */
    public void testFirstFileWinsListingFailureAfterTheAnchorReadStarted() {
        AnchorReadFixture fixture = new AnchorReadFixture(Set.of());
        fixture.failOnPage = 2;
        fixture.metadataNotice = "discarded anchor notice";
        try (var cache = new ExternalSourceCacheService(cacheEnabledSettings())) {
            PlainActionFuture<ExternalSourceResolution> future = fixture.resolve(cache);
            assertFalse("must drain the read before finishing the resolve", future.isDone());
            assertEquals(Map.of(AnchorReadFixture.ANCHOR, 1), fixture.reads);
            fixture.release(AnchorReadFixture.ANCHOR, null);
            Exception e = expectThrows(Exception.class, () -> future.actionGet(10, TimeUnit.SECONDS));
            assertThat(ExceptionsHelper.stackTrace(e), containsString("page 2 unavailable"));
            assertEquals(0, cache.usageStats().get("schema_cache.count"));
            assertEquals("settling the abandoned read starts nothing else", Map.of(AnchorReadFixture.ANCHOR, 1), fixture.reads);
        }
    }

    /** An unbounded (eager-stats) listing is not watched: the anchor is read only after the listing completed. */
    public void testFirstFileWinsUnboundedListingReadsTheAnchorAfterTheListing() {
        AnchorReadFixture fixture = new AnchorReadFixture(null);
        PlainActionFuture<ExternalSourceResolution> future = fixture.resolve(null);
        for (int round = 0; round < 10 && future.isDone() == false; round++) {
            fixture.releaseAll();
        }
        assertNotNull(soleResolvedSource(future.actionGet(10, TimeUnit.SECONDS), GLOB));
        assertThat(fixture.events.indexOf("list:end"), lessThan(fixture.events.indexOf("read:" + AnchorReadFixture.ANCHOR)));
    }

    /**
     * A speculation on another file, or another version of the anchor, is waited out whatever its outcome, then the
     * listed anchor is read; one on the same file and version is adopted, failure included.
     */
    public void testAnchorSpeculationIsAdoptedOnlyForTheListedAnchor() {
        StoragePath anchor = StoragePath.of("s3://bucket/data/a.parquet");
        ListingHint hint = new ListingHint(100, 7, 1, "v1");
        List<ExternalSourceResolver.AnchorSpeculation> misses = List.of(
            new ExternalSourceResolver.AnchorSpeculation(StoragePath.of("s3://bucket/data/b.parquet"), hint, () -> false),
            new ExternalSourceResolver.AnchorSpeculation(anchor, new ListingHint(100, 7, 1, "v2"), () -> false)
        );
        for (ExternalSourceResolver.AnchorSpeculation miss : misses) {
            AtomicInteger resolves = new AtomicInteger();
            PlainActionFuture<ExternalSourceMetadata> future = new PlainActionFuture<>();
            ExternalSourceResolver.adoptOrResolveAnchor(miss, anchor, hint, Runnable::run, l -> {
                resolves.incrementAndGet();
                l.onResponse(null);
            }, future);
            assertFalse("waits for the guess to settle", future.isDone());
            assertTrue(miss.io.cancelled());
            miss.result.onFailure(new IllegalStateException("guess failed"));
            assertNull("the listed anchor's own read answers", future.actionGet(10, TimeUnit.SECONDS));
            assertEquals(1, resolves.get());
        }

        ExternalSourceResolver.AnchorSpeculation hit = new ExternalSourceResolver.AnchorSpeculation(anchor, hint, () -> false);
        PlainActionFuture<ExternalSourceMetadata> future = new PlainActionFuture<>();
        ExternalSourceResolver.adoptOrResolveAnchor(
            hit,
            anchor,
            hint,
            Runnable::run,
            l -> fail("an adopted speculation is not read again"),
            future
        );
        hit.result.onFailure(new IllegalStateException("anchor unreadable"));
        assertEquals(
            "anchor unreadable",
            expectThrows(IllegalStateException.class, () -> future.actionGet(10, TimeUnit.SECONDS)).getMessage()
        );
    }

    public void testAnchorFallbackDispatchesToMetadataExecutor() {
        StoragePath anchor = StoragePath.of("s3://bucket/data/a.parquet");
        ListingHint hint = new ListingHint(100, 7, 1, "v1");
        var hit = new ExternalSourceResolver.AnchorSpeculation(anchor, hint, () -> false);
        PlainActionFuture<ExternalSourceMetadata> future = new PlainActionFuture<>();
        AtomicReference<Runnable> scheduled = new AtomicReference<>();
        ExternalSourceResolver.adoptOrResolveAnchor(hit, anchor, hint, scheduled::set, l -> {
            assertFalse(StorageRetryCancellation.isSpeculativeRead());
            l.onResponse(null);
        }, future);
        hit.io.run(() -> hit.result.onFailure(hit.io.admissionMiss()));
        assertFalse("the retry must not run inline on the storage completion thread", future.isDone());
        scheduled.get().run();
        assertNull(future.actionGet(10, TimeUnit.SECONDS));
    }

    public void testAnchorFallbackReportsExecutorRejection() {
        StoragePath anchor = StoragePath.of("s3://bucket/data/a.parquet");
        ListingHint hint = new ListingHint(100, 7, 1, "v1");
        var hit = new ExternalSourceResolver.AnchorSpeculation(anchor, hint, () -> false);
        PlainActionFuture<ExternalSourceMetadata> future = new PlainActionFuture<>();
        var rejection = new EsRejectedExecutionException("metadata executor rejected fallback", true);
        ExternalSourceResolver.adoptOrResolveAnchor(
            hit,
            anchor,
            hint,
            ignored -> { throw rejection; },
            l -> fail("rejected fallback must not read"),
            future
        );
        hit.result.onFailure(hit.io.admissionMiss());
        assertSame(rejection, expectThrows(EsRejectedExecutionException.class, () -> future.actionGet(10, TimeUnit.SECONDS)));
    }

    public void testAnchorFallbackDoesNotReadAfterQueryCancellation() {
        StoragePath anchor = StoragePath.of("s3://bucket/data/a.parquet");
        ListingHint hint = new ListingHint(100, 7, 1, "v1");
        AtomicBoolean cancelled = new AtomicBoolean();
        var hit = new ExternalSourceResolver.AnchorSpeculation(anchor, hint, cancelled::get);
        PlainActionFuture<ExternalSourceMetadata> future = new PlainActionFuture<>();
        AtomicReference<Runnable> scheduled = new AtomicReference<>();
        hit.io.retryAfter(1000, (command, delay, executor) -> scheduled.set(command), () -> 0);
        hit.result.onFailure(new IllegalStateException("discarded retryable failure"));
        ExternalSourceResolver.adoptOrResolveAnchor(
            hit,
            anchor,
            hint,
            ignored -> fail("a cancelled fallback must not submit metadata work"),
            l -> fail("a cancelled fallback must not read"),
            future
        );
        cancelled.set(true);
        scheduled.get().run();
        expectThrows(TaskCancelledException.class, () -> future.actionGet(10, TimeUnit.SECONDS));
    }

    /**
     * A listing of {@code s3://bucket/data/} in pages of two, Spark litter first, whose metadata reads are parked until
     * released. {@code events} records each page fetch, the end of the listing, and each read start, in order.
     */
    private final class AnchorReadFixture {
        static final String ANCHOR = "s3://bucket/data/part-0.parquet";
        static final List<DatasetField> SCHEMA = List.of(attr("emp_no", DataType.INTEGER));
        private static final int PAGE = 2;

        final List<String> events = Collections.synchronizedList(new ArrayList<>());
        final Map<String, Integer> reads = new ConcurrentHashMap<>();
        private final Map<String, ActionListener<SourceMetadata>> parked = new ConcurrentHashMap<>();
        private final Map<String, StorageObject> parkedObjects = new ConcurrentHashMap<>();
        private final Map<String, List<DatasetField>> schemas = new HashMap<>();
        private final List<StorageEntry> listing = new ArrayList<>(List.of(entry("s3://bucket/data/_SUCCESS", 0)));
        @Nullable
        private final Set<String> pathsRequiringStats;
        int failOnPage = -1;
        boolean singlePermit;
        boolean cancellableGet;
        final AtomicInteger abortedGets = new AtomicInteger();
        @Nullable
        String metadataNotice;
        /** Once a read was released with a failure, later reads fail with it at once (a fall-through factory re-reads). */
        @Nullable
        private volatile Exception failure;

        /** @param pathsRequiringStats {@code Set.of()} for a bounded schema sample, {@code null} for an eager-stats (unbounded) listing */
        AnchorReadFixture(@Nullable Set<String> pathsRequiringStats) {
            this.pathsRequiringStats = pathsRequiringStats;
            for (int i = 0; i < 5; i++) {
                String path = "s3://bucket/data/part-" + i + ".parquet";
                listing.add(entry(path, 100 + i));
                schemas.put(path, SCHEMA);
            }
        }

        PlainActionFuture<ExternalSourceResolution> resolve(@Nullable ExternalSourceCacheService cache) {
            StubStorageProvider provider = new StubStorageProvider(Map.of(PREFIX, listing), schemas) {
                @Override
                public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
                    if (cancellableGet == false) {
                        return super.newObject(path, length, lastModified);
                    }
                    return new StubStorageObject(path, length) {
                        @Override
                        public Releasable startReadBytesAsync(
                            long position,
                            long length,
                            DirectBufferFactory factory,
                            Executor executor,
                            ActionListener<DirectReadBuffer> listener
                        ) {
                            return () -> {
                                abortedGets.incrementAndGet();
                                listener.onFailure(new TaskCancelledException("GET aborted"));
                            };
                        }
                    };
                }

                @Override
                public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
                    StorageIterator entries = super.listObjects(prefix, recursive);
                    return new StorageIterator() {
                        private int served;
                        private int fetchedPages;
                        private boolean ended;

                        @Override
                        public boolean hasNext() {
                            if (served == fetchedPages * PAGE && ended == false) {
                                int page = fetchedPages + 1;
                                if (page == failOnPage) {
                                    throw new UncheckedIOException(new IOException("page " + page + " unavailable"));
                                }
                                fetchedPages = page;
                                events.add("page:" + page);
                            }
                            boolean more = entries.hasNext();
                            if (more == false && ended == false) {
                                ended = true;
                                events.add("list:end");
                            }
                            return more;
                        }

                        @Override
                        public StorageEntry next() {
                            served++;
                            return entries.next();
                        }

                        @Override
                        public void close() throws IOException {
                            entries.close();
                            events.add("list:closed");
                        }
                    };
                }
            };
            StubFormatReader reader = new StubFormatReader(schemas) {
                @Override
                public void metadataAsync(StorageObject object, Executor executor, ActionListener<SourceMetadata> listener) {
                    String path = object.path().toString();
                    events.add("read:" + path);
                    reads.merge(path, 1, Integer::sum);
                    if (failure != null) {
                        listener.onFailure(failure);
                        return;
                    }
                    if (singlePermit || cancellableGet) {
                        object.readBytesAsync(
                            0,
                            1,
                            DirectBufferFactory.forBreaker(NoopCircuitBreaker.INSTANCE),
                            executor,
                            ActionListener.wrap(buffer -> {
                                buffer.close();
                                listener.onResponse(metadata(object));
                                // Like ORC's reader, a format library may return an error without the original cause.
                            }, e -> listener.onFailure(new IOException("could not read metadata")))
                        );
                        return;
                    }
                    parkedObjects.put(path, object);
                    parked.put(path, listener);
                }
            };
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(
                createResolverWithReader(
                    provider,
                    reader,
                    cache,
                    singlePermit || cancellableGet
                        ? Settings.builder().put(ExternalSourceSettings.MAX_CONCURRENT_REQUESTS.getKey(), singlePermit ? 1 : 2).build()
                        : Settings.EMPTY
                ),
                List.of(GLOB),
                Map.of(GLOB, new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS))),
                null,
                null,
                pathsRequiringStats,
                future
            );
            return future;
        }

        /** Completes the parked read of {@code path} with its metadata, or with {@code failure}. */
        void release(String path, @Nullable Exception failure) {
            ActionListener<SourceMetadata> listener = parked.remove(path);
            assertNotNull("no read of " + path + " is parked", listener);
            if (failure != null) {
                this.failure = failure;
                listener.onFailure(failure);
            } else {
                ActionListener.completeWith(listener, () -> metadata(parkedObjects.get(path)));
            }
        }

        /** Fails every read from now on, as a reader of an unreadable anchor would. */
        void failReadsWith(Exception e) {
            failure = e;
        }

        void releaseAll() {
            for (String path : List.copyOf(parked.keySet())) {
                release(path, null);
            }
        }

        private SourceMetadata metadata(StorageObject object) {
            return new StubSourceMetadata(object.path().toString(), SCHEMA) {
                @Override
                public List<String> warnings() {
                    return metadataNotice == null ? List.of() : List.of(metadataNotice);
                }
            };
        }
    }

    // ===== Async fan-out tests =====

    private static void burnCpu(long nanos) {
        long start = ThreadCpuTimer.currentNanos();
        while (ThreadCpuTimer.elapsedNanos(start) < nanos) {
            Thread.onSpinWait();
        }
    }

    /**
     * Planning CPU, executor path: a synchronous reader's {@code metadata} runs on the resolver's metadata-read
     * executor through the task hook, so every call sees an open measurement of the bound tracker, CPU burned there is
     * counted, and time slept there is not.
     */
    public void testPlanningCpuMetersExecutorTasksAndSkipsWaits() throws Exception {
        assumeTrue("thread CPU time unsupported", ThreadCpuTimer.currentNanos() >= 0);
        int fileCount = 8;
        long burnNanos = TimeUnit.MILLISECONDS.toNanos(2);
        long sleepMillis = 50;
        PlanningCpuTracker tracker = new PlanningCpuTracker();
        AtomicInteger calls = new AtomicInteger();
        AtomicInteger unmetered = new AtomicInteger();

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        List<StorageEntry> listing = new ArrayList<>();
        List<DatasetField> schema = List.of(attr("emp_no", DataType.INTEGER), attr("name", DataType.KEYWORD));
        for (int i = 0; i < fileCount; i++) {
            String path = String.format(Locale.ROOT, "s3://bucket/data/file%02d.parquet", i);
            schemasByPath.put(path, schema);
            listing.add(entry(path, 100 + i));
        }
        FormatReader reader = new StubFormatReader(schemasByPath) {
            @Override
            public SourceMetadata metadata(StorageObject object) {
                calls.incrementAndGet();
                if (tracker.isMeteringCurrentThread() == false) {
                    unmetered.incrementAndGet();
                }
                burnCpu(burnNanos);
                try {
                    Thread.sleep(sleepMillis);
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                }
                return super.metadata(object);
            }
        };
        ExecutorService resolverExecutor = Executors.newFixedThreadPool(4);
        try {
            String glob = "s3://bucket/data/*.parquet";
            Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
            listingsByPrefix.put(StoragePath.of(glob).patternPrefix().toString(), listing);
            ExternalSourceResolver resolver = createResolverWithAsyncReader(schemasByPath, listingsByPrefix, reader, resolverExecutor, 4);
            resolver.planningCpu(tracker);
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>(Map.of("schema_resolution", "union_by_name"))), future);
            ExternalSourceResolution resolution = future.actionGet(30, TimeUnit.SECONDS);
            assertNotNull(soleResolvedSource(resolution, glob));
            assertEquals(fileCount, calls.get());
            assertEquals("every metadata read must run inside a planning CPU measurement", 0, unmetered.get());
            assertThat(tracker.cpuNanos(), greaterThanOrEqualTo(fileCount * burnNanos));
            assertThat(tracker.cpuNanos(), lessThan(fileCount * TimeUnit.MILLISECONDS.toNanos(sleepMillis)));
        } finally {
            resolverExecutor.shutdownNow();
        }
    }

    /**
     * Planning CPU, initial dispatch: {@code resolve} hands the whole resolution to the metadata-read executor, which can
     * complete it and finish planning while the calling thread's measurement is still open. The CPU the caller spent
     * before the dispatch must be committed by then, or it is dropped from the frozen total.
     */
    public void testPlanningCpuCommittedBeforeInitialDispatch() throws Exception {
        assumeTrue("thread CPU time unsupported", ThreadCpuTimer.currentNanos() >= 0);
        long burnNanos = TimeUnit.MILLISECONDS.toNanos(50);
        PlanningCpuTracker tracker = new PlanningCpuTracker();
        String path = "s3://bucket/data/file00.parquet";
        Map<String, List<DatasetField>> schemasByPath = Map.of(path, List.of(attr("emp_no", DataType.INTEGER)));
        String glob = "s3://bucket/data/*.parquet";
        Map<String, List<StorageEntry>> listingsByPrefix = Map.of(
            StoragePath.of(glob).patternPrefix().toString(),
            List.of(entry(path, 100))
        );
        ExecutorService resolverExecutor = Executors.newFixedThreadPool(2);
        CountDownLatch finished = new CountDownLatch(1);
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        try {
            ExternalSourceResolver resolver = createResolverWithAsyncReader(
                schemasByPath,
                listingsByPrefix,
                new StubFormatReader(schemasByPath),
                resolverExecutor,
                2
            );
            resolver.planningCpu(tracker);
            Thread caller = new Thread(() -> tracker.meteredCpu(() -> {
                burnCpu(burnNanos);
                resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>()), future);
                // Holds the measurement open, as a slow unwind would, until planning has finished.
                safeAwait(finished);
            }));
            caller.start();
            try {
                assertNotNull(soleResolvedSource(future.actionGet(30, TimeUnit.SECONDS), glob));
                assertThat(tracker.finish(), greaterThanOrEqualTo(burnNanos));
            } finally {
                finished.countDown();
                safeJoin(caller);
            }
        } finally {
            resolverExecutor.shutdownNow();
        }
    }

    /**
     * Planning CPU, foreign-thread path: the reader completes on its own pool, never on the resolver executor. The
     * resolver's continuation (where it collects the metadata warnings) runs there inside the factory listener's
     * measurement, so the probe in {@code warnings()} must see an open measurement on every read-pool thread and the
     * CPU it burns there must be counted. The read-pool threads are named so the probe ignores calls on other threads.
     * <p>
     * Reads complete only once the initial dispatch loop has used up its permits, so the remaining files are dispatched
     * by fan-out continuations on the resolver executor. The probe in {@code metadataAsync} checks that those
     * dispatches run inside a measurement too.
     */
    public void testPlanningCpuMetersForeignCompletionThreads() throws Exception {
        assumeTrue("thread CPU time unsupported", ThreadCpuTimer.currentNanos() >= 0);
        int permits = 4;
        int fileCount = 8;
        long burnNanos = TimeUnit.MILLISECONDS.toNanos(2);
        String readPoolThreadName = "planning-cpu-read-pool";
        PlanningCpuTracker tracker = new PlanningCpuTracker();
        AtomicInteger meteredOnReadPool = new AtomicInteger();
        AtomicInteger unmeteredOnReadPool = new AtomicInteger();
        AtomicInteger dispatches = new AtomicInteger();
        AtomicInteger dispatchedByInitialLoop = new AtomicInteger();
        AtomicInteger unmeteredDispatches = new AtomicInteger();
        CountDownLatch initialLoopDone = new CountDownLatch(1);

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        List<StorageEntry> listing = new ArrayList<>();
        List<DatasetField> schema = List.of(attr("emp_no", DataType.INTEGER), attr("name", DataType.KEYWORD));
        for (int i = 0; i < fileCount; i++) {
            String path = String.format(Locale.ROOT, "s3://bucket/data/file%02d.parquet", i);
            schemasByPath.put(path, schema);
            listing.add(entry(path, 100 + i));
        }
        ExecutorService resolverExecutor = Executors.newSingleThreadExecutor();
        ExecutorService readPool = Executors.newFixedThreadPool(permits, r -> new Thread(r, readPoolThreadName));
        AsyncStubFormatReader reader = new AsyncStubFormatReader(schemasByPath, readPool, null, 0, null) {
            @Override
            public void metadataAsync(StorageObject object, Executor executor, ActionListener<SourceMetadata> listener) {
                if (dispatches.getAndIncrement() == 0) {
                    // The single resolver thread is running the initial dispatch loop, so this runs once that loop is done.
                    resolverExecutor.execute(() -> {
                        dispatchedByInitialLoop.set(dispatches.get());
                        initialLoopDone.countDown();
                    });
                }
                if (tracker.isMeteringCurrentThread() == false) {
                    unmeteredDispatches.incrementAndGet();
                }
                super.metadataAsync(object, executor, ActionListener.runBefore(listener, () -> safeAwait(initialLoopDone)));
            }

            @Override
            public SourceMetadata metadata(StorageObject object) {
                SourceMetadata base = super.metadata(object);
                return new StubSourceMetadata(base.location(), base.schema()) {
                    @Override
                    public List<String> warnings() {
                        if (Thread.currentThread().getName().equals(readPoolThreadName)) {
                            if (tracker.isMeteringCurrentThread()) {
                                meteredOnReadPool.incrementAndGet();
                            } else {
                                unmeteredOnReadPool.incrementAndGet();
                            }
                            burnCpu(burnNanos);
                        }
                        return super.warnings();
                    }
                };
            }
        };
        try {
            String glob = "s3://bucket/data/*.parquet";
            Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
            listingsByPrefix.put(StoragePath.of(glob).patternPrefix().toString(), listing);
            ExternalSourceResolver resolver = createResolverWithAsyncReader(
                schemasByPath,
                listingsByPrefix,
                reader,
                resolverExecutor,
                permits
            );
            resolver.planningCpu(tracker);
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>(Map.of("schema_resolution", "union_by_name"))), future);
            ExternalSourceResolution resolution = future.actionGet(30, TimeUnit.SECONDS);
            assertNotNull(soleResolvedSource(resolution, glob));
            assertEquals(fileCount, reader.totalReads.get());
            assertEquals("the initial dispatch loop must use up its permits", permits, dispatchedByInitialLoop.get());
            assertEquals(fileCount, dispatches.get());
            assertEquals(
                "dispatches, including those from fan-out continuations, must run inside a planning CPU measurement",
                0,
                unmeteredDispatches.get()
            );
            assertEquals(
                "resolver continuations on the read pool must run inside a planning CPU measurement",
                0,
                unmeteredOnReadPool.get()
            );
            assertThat(meteredOnReadPool.get(), greaterThanOrEqualTo(fileCount));
            assertThat(tracker.cpuNanos(), greaterThanOrEqualTo(fileCount * burnNanos));
        } finally {
            resolverExecutor.shutdownNow();
            readPool.shutdownNow();
        }
    }

    /**
     * Planning CPU, permit release: a release can complete the gather and let the rest of planning reach
     * {@code finish()} on another thread, which drops a measurement still open here, so each read's CPU must be
     * committed before its permit is released. Every executor task holds its measurement open past the release, as a
     * slow unwind would, until planning has finished. The reads start burning together, after every dispatch has
     * committed its CPU, so the total committed from then on is what the reads committed before their releases.
     */
    public void testPlanningCpuCommittedBeforePermitRelease() {
        assumeTrue("thread CPU time unsupported", ThreadCpuTimer.currentNanos() >= 0);
        int fileCount = 4;
        long burnNanos = TimeUnit.MILLISECONDS.toNanos(5);
        PlanningCpuTracker tracker = new PlanningCpuTracker();
        AtomicLong committedBeforeReads = new AtomicLong();
        CyclicBarrier readsInFlight = new CyclicBarrier(fileCount, () -> committedBeforeReads.set(tracker.cpuNanos()));
        CountDownLatch finished = new CountDownLatch(1);

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        List<StorageEntry> listing = new ArrayList<>();
        List<DatasetField> schema = List.of(attr("emp_no", DataType.INTEGER), attr("name", DataType.KEYWORD));
        for (int i = 0; i < fileCount; i++) {
            String path = String.format(Locale.ROOT, "s3://bucket/data/file%02d.parquet", i);
            schemasByPath.put(path, schema);
            listing.add(entry(path, 100 + i));
        }
        FormatReader reader = new StubFormatReader(schemasByPath) {
            @Override
            public SourceMetadata metadata(StorageObject object) {
                safeAwait(readsInFlight);
                burnCpu(burnNanos);
                return super.metadata(object);
            }
        };
        // A held task keeps its thread, so the pool must grow past the tasks it holds.
        ExecutorService resolverExecutor = Executors.newCachedThreadPool();
        try {
            String glob = "s3://bucket/data/*.parquet";
            Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
            listingsByPrefix.put(StoragePath.of(glob).patternPrefix().toString(), listing);
            ExternalSourceResolver resolver = createResolverWithAsyncReader(
                schemasByPath,
                listingsByPrefix,
                reader,
                command -> resolverExecutor.execute(() -> tracker.meteredCpu(() -> {
                    command.run();
                    // Holds the measurement open past the permit release, as a slow unwind would, until planning has finished.
                    safeAwait(finished);
                })),
                fileCount
            );
            resolver.planningCpu(tracker);
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>(Map.of("schema_resolution", "union_by_name"))), future);
            assertNotNull(soleResolvedSource(future.actionGet(30, TimeUnit.SECONDS), glob));
            assertThat(tracker.finish() - committedBeforeReads.get(), greaterThanOrEqualTo(fileCount * burnNanos));
        } finally {
            finished.countDown();
            terminate(resolverExecutor);
        }
    }

    /**
     * The multi-file fan-out must overlap per-file metadata reads up to the configured permit count
     * even when the resolver executor is a single thread, and must never exceed it. A synchronous /
     * thread-per-read resolver pinned to one thread could only ever have one read in flight; observing
     * a max in-flight equal to the permit count therefore proves both the permit bound and that the
     * pool thread is released across the (simulated) network read. Pinned to {@code union_by_name}:
     * omitted config is {@code first_file_wins} and only reads the anchor footer.
     */
    public void testAsyncFanOutRespectsPermitBoundBeyondResolverThreads() throws Exception {
        int permits = 4;
        int fileCount = 40;

        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        List<StorageEntry> listing = new java.util.ArrayList<>();
        List<DatasetField> schema = List.of(attr("emp_no", DataType.INTEGER), attr("name", DataType.KEYWORD));
        for (int i = 0; i < fileCount; i++) {
            String path = String.format(Locale.ROOT, "s3://bucket/data/file%02d.parquet", i);
            schemasByPath.put(path, schema);
            listing.add(entry(path, 100 + i));
        }

        ExecutorService resolverExecutor = Executors.newSingleThreadExecutor();
        ExecutorService readPool = Executors.newFixedThreadPool(permits);
        CountDownLatch gate = new CountDownLatch(1);
        AsyncStubFormatReader reader = new AsyncStubFormatReader(schemasByPath, readPool, gate, permits, null);
        try {
            String glob = "s3://bucket/data/*.parquet";
            ExternalSourceResolution resolution = resolveWithAsyncReader(
                glob,
                schemasByPath,
                listing,
                reader,
                resolverExecutor,
                permits,
                Map.of("schema_resolution", "union_by_name")
            );

            assertNotNull(soleResolvedSource(resolution, glob));
            assertEquals("max in-flight reads must equal the permit count", permits, reader.maxInFlight.get());
            assertEquals("all files must be read", fileCount, reader.totalReads.get());
        } finally {
            resolverExecutor.shutdownNow();
            readPool.shutdownNow();
        }
    }

    /**
     * A single per-file read failure on the reconciliation path (UNION_BY_NAME) must fail the whole
     * resolve promptly rather than hang or return a partial result. The failure originates in the
     * async reader and must surface through the listener-driven gather.
     */
    public void testAsyncFanOutFailsFastOnReadError() throws Exception {
        int fileCount = 12;
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        List<StorageEntry> listing = new java.util.ArrayList<>();
        List<DatasetField> schema = List.of(attr("emp_no", DataType.INTEGER), attr("name", DataType.KEYWORD));
        String failPath = null;
        for (int i = 0; i < fileCount; i++) {
            String path = String.format(Locale.ROOT, "s3://bucket/data/file%02d.parquet", i);
            schemasByPath.put(path, schema);
            listing.add(entry(path, 100 + i));
            if (i == fileCount / 2) {
                failPath = path;
            }
        }

        ExecutorService resolverExecutor = Executors.newSingleThreadExecutor();
        ExecutorService readPool = Executors.newFixedThreadPool(4);
        // gate == null: reads complete without a concurrency rendezvous so the fast-fail short-circuit
        // (which drains the remaining files without issuing reads) cannot deadlock on an unmet barrier.
        AsyncStubFormatReader reader = new AsyncStubFormatReader(schemasByPath, readPool, null, 0, failPath);
        try {
            String glob = "s3://bucket/data/*.parquet";
            Map<String, Object> config = Map.of("schema_resolution", "union_by_name");

            Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
            StoragePath sp = StoragePath.of(glob);
            listingsByPrefix.put(sp.patternPrefix().toString(), listing);
            ExternalSourceResolver resolver = createResolverWithAsyncReader(schemasByPath, listingsByPrefix, reader, resolverExecutor, 4);

            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>(config)), future);

            Exception e = expectThrows(Exception.class, () -> future.actionGet(30, TimeUnit.SECONDS));
            // Read failure with a URI-bearing message surfaces as a 400 with the path redacted.
            assertEquals(RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
            assertThat("full storage path must not appear in user-facing message", e.getMessage(), not(containsString("s3://")));
        } finally {
            resolverExecutor.shutdownNow();
            readPool.shutdownNow();
        }
    }

    // ===== Security context preservation tests =====

    /**
     * Regression test for a lost security context (issue 152978): when an async metadata read
     * completes on a thread the resolver does not control -- e.g. a native async storage SDK's own
     * I/O thread (AWS's Netty-backed S3 client, for a real Parquet-on-S3 query), which never had the
     * calling request's {@link ThreadContext} installed -- the {@code resolve()} completion listener
     * must still observe the calling request's context. Without the fix, the listener chain runs
     * synchronously on that foreign thread all the way back into {@code EsqlSession} and the
     * subsequent compute transport send, which finds no {@code Authentication} in context and throws
     * "there should always be a user". {@link AsyncStubFormatReader} stands in for the native SDK by
     * completing on a dedicated pool distinct from both the resolver executor and this test thread.
     */
    public void testResolveRestoresCallerThreadContextAcrossAsyncCompletion() throws Exception {
        String headerName = "x-test-auth-marker";
        String headerValue = "authenticated-user";
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        threadContext.putHeader(headerName, headerValue);

        String path = "s3://bucket/data/file.parquet";
        Map<String, List<DatasetField>> schemasByPath = Map.of(path, List.of(attr("id", DataType.LONG)));
        String glob = "s3://bucket/data/*.parquet";
        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
        listingsByPrefix.put(StoragePath.of(glob).patternPrefix().toString(), List.of(entry(path, 100)));

        ExecutorService resolverExecutor = Executors.newSingleThreadExecutor();
        // Distinct from resolverExecutor and from this test thread: stands in for a native async
        // storage SDK's own I/O thread, which the resolver never dispatches onto and which never had
        // this request's ThreadContext installed.
        ExecutorService ioPool = Executors.newSingleThreadExecutor();
        AsyncStubFormatReader reader = new AsyncStubFormatReader(schemasByPath, ioPool, null, 0, null);
        try {
            ExternalSourceResolver resolver = createResolverWithAsyncReader(
                schemasByPath,
                listingsByPrefix,
                reader,
                resolverExecutor,
                ExternalSourceResolver.DEFAULT_METADATA_READ_CONCURRENCY,
                threadContext
            );

            AtomicReference<String> observedHeaderOnResponse = new AtomicReference<>();
            AtomicReference<Thread> completionThread = new AtomicReference<>();
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            // Captures the header inside the resolve() completion callback itself: ContextPreservingActionListener
            // only restores the calling request's context for the duration of that callback, so the assertion must
            // happen there rather than after future.actionGet() returns on this (unrelated) test thread.
            ActionListener<ExternalSourceResolution> capturingListener = ActionListener.wrap(resolution -> {
                observedHeaderOnResponse.set(threadContext.getHeader(headerName));
                completionThread.set(Thread.currentThread());
                future.onResponse(resolution);
            }, future::onFailure);

            resolvePaths(resolver, List.of(glob), Map.of(glob, Map.of()), capturingListener);
            ExternalSourceResolution resolution = future.actionGet(30, TimeUnit.SECONDS);

            assertNotNull(soleResolvedSource(resolution, glob));
            assertNotEquals(
                "the completion must run off this test thread to actually exercise cross-thread context restoration",
                Thread.currentThread(),
                completionThread.get()
            );
            assertEquals(
                "the calling request's ThreadContext header must be visible inside the resolve() completion listener "
                    + "even though the async metadata read completed on an unrelated I/O thread",
                headerValue,
                observedHeaderOnResponse.get()
            );
        } finally {
            resolverExecutor.shutdownNow();
            ioPool.shutdownNow();
        }
    }

    /**
     * After an async metadata read completes on a foreign I/O thread (no request
     * {@link ThreadContext}), the per-file continuation scheduled on
     * {@code metadataReadExecutor} must still see the header captured at resolver construction.
     */
    public void testPerFileMetadataTaskSeesCallerHeaderAfterForeignCompletion() throws Exception {
        String headerName = "x-test-auth-marker";
        String headerValue = "authenticated-user";
        ThreadContext threadContext = new ThreadContext(Settings.EMPTY);
        threadContext.putHeader(headerName, headerValue);

        String path = "s3://bucket/data/file.parquet";
        Map<String, List<DatasetField>> schemasByPath = Map.of(path, List.of(attr("id", DataType.LONG)));
        String glob = "s3://bucket/data/*.parquet";
        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
        listingsByPrefix.put(StoragePath.of(glob).patternPrefix().toString(), List.of(entry(path, 100)));

        ExecutorService resolverExecutor = Executors.newSingleThreadExecutor();
        ExecutorService ioPool = Executors.newSingleThreadExecutor();
        AtomicReference<String> headerOnPerFileTask = new AtomicReference<>();
        AtomicReference<String> headerOnForeignThread = new AtomicReference<>();
        FormatReader reader = new NoConfigFormatReader() {
            @Override
            public void metadataAsync(StorageObject object, Executor executor, ActionListener<SourceMetadata> listener) {
                ioPool.execute(() -> {
                    headerOnForeignThread.set(threadContext.getHeader(headerName));
                    executor.execute(() -> {
                        headerOnPerFileTask.set(threadContext.getHeader(headerName));
                        listener.onResponse(new StubSourceMetadata(object.path().toString(), schemasByPath.get(object.path().toString())));
                    });
                });
            }

            @Override
            public SourceMetadata metadata(StorageObject object) {
                return new StubSourceMetadata(object.path().toString(), schemasByPath.get(object.path().toString()));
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
        try {
            ExternalSourceResolver resolver = createResolverWithAsyncReader(
                schemasByPath,
                listingsByPrefix,
                reader,
                resolverExecutor,
                ExternalSourceResolver.DEFAULT_METADATA_READ_CONCURRENCY,
                threadContext
            );
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
                assertNull(threadContext.getHeader(headerName));
                resolvePaths(resolver, List.of(glob), Map.of(glob, Map.of()), future);
                assertNotNull(soleResolvedSource(future.actionGet(30, TimeUnit.SECONDS), glob));
            }
            assertNull("foreign I/O thread must not inherit the request header", headerOnForeignThread.get());
            assertEquals(
                "per-file task on metadataReadExecutor must see the header captured at construction",
                headerValue,
                headerOnPerFileTask.get()
            );
        } finally {
            resolverExecutor.shutdownNow();
            ioPool.shutdownNow();
        }
    }

    /**
     * Regression test for elastic/elasticsearch#153780: the Hive-partition shadow-column warning
     * must be attached to {@link ExternalSourceResolution} even though the schema reconciliation
     * that detects the collision (and calls {@code warnOnShadowedColumns}) runs on the resolver's
     * real, forking executor rather than the calling thread. Every other collision test (e.g.
     * {@link #testPartitionColumnConflictPartitionWins}) uses {@link EsExecutors#DIRECT_EXECUTOR_SERVICE},
     * which never actually hops threads. This mirrors
     * {@link #testResolveRestoresCallerThreadContextAcrossAsyncCompletion} by using a dedicated
     * {@link AsyncStubFormatReader} I/O pool distinct from both the resolver executor and this test thread.
     * <p>
     * Warnings live on the resolution object, not on {@link ThreadContext}: a resolve-time
     * {@code HeaderWarning} flush is discarded when {@code ContextPreservingActionListener} closes.
     */
    public void testShadowWarningReachesCallerAcrossAsyncCompletion() throws Exception {
        List<DatasetField> schema = List.of(attr("year", DataType.KEYWORD), attr("name", DataType.KEYWORD));
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        schemasByPath.put("s3://bucket/data/year=2024/file1.parquet", schema);
        schemasByPath.put("s3://bucket/data/year=2023/file2.parquet", schema);

        String glob = "s3://bucket/data/year=*/*.parquet";
        List<StorageEntry> listing = List.of(
            entry("s3://bucket/data/year=2024/file1.parquet", 100),
            entry("s3://bucket/data/year=2023/file2.parquet", 200)
        );
        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
        listingsByPrefix.put(StoragePath.of(glob).patternPrefix().toString(), listing);

        ExecutorService resolverExecutor = Executors.newSingleThreadExecutor();
        // Distinct from resolverExecutor and this test thread, so the schema reconciliation that
        // detects the collision and warns genuinely completes off both.
        ExecutorService ioPool = Executors.newSingleThreadExecutor();
        AsyncStubFormatReader reader = new AsyncStubFormatReader(schemasByPath, ioPool, null, 0, null);
        try {
            ExternalSourceResolver resolver = createResolverWithAsyncReader(
                schemasByPath,
                listingsByPrefix,
                reader,
                resolverExecutor,
                ExternalSourceResolver.DEFAULT_METADATA_READ_CONCURRENCY,
                threadContext
            );

            AtomicReference<Thread> completionThread = new AtomicReference<>();
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            ActionListener<ExternalSourceResolution> capturingListener = ActionListener.wrap(resolution -> {
                completionThread.set(Thread.currentThread());
                future.onResponse(resolution);
            }, future::onFailure);

            resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>()), capturingListener);
            ExternalSourceResolution resolution = future.actionGet(30, TimeUnit.SECONDS);

            assertNotNull(soleResolvedSource(resolution, glob));
            assertNotEquals(
                "the completion must run off this test thread to actually exercise cross-thread warning propagation",
                Thread.currentThread(),
                completionThread.get()
            );
            List<String> warnings = resolution.warnings();
            assertEquals("summary + one detail", 2, warnings.size());
            assertThat(warnings.get(0), containsString("Columns named like a partition key are read from the path"));
            assertThat(
                "the shadow warning must ride the resolution object even though reconciliation ran off the calling thread",
                warnings.get(1),
                containsString("column [year]: also a partition key")
            );
        } finally {
            resolverExecutor.shutdownNow();
            ioPool.shutdownNow();
        }
    }

    private ExternalSourceResolution resolveWithAsyncReader(
        String glob,
        Map<String, List<DatasetField>> schemasByPath,
        List<StorageEntry> listing,
        FormatReader reader,
        Executor resolverExecutor,
        int permits
    ) {
        return resolveWithAsyncReader(glob, schemasByPath, listing, reader, resolverExecutor, permits, Map.of());
    }

    private ExternalSourceResolution resolveWithAsyncReader(
        String glob,
        Map<String, List<DatasetField>> schemasByPath,
        List<StorageEntry> listing,
        FormatReader reader,
        Executor resolverExecutor,
        int permits,
        Map<String, Object> config
    ) {
        Map<String, List<StorageEntry>> listingsByPrefix = new HashMap<>();
        StoragePath sp = StoragePath.of(glob);
        listingsByPrefix.put(sp.patternPrefix().toString(), listing);
        ExternalSourceResolver resolver = createResolverWithAsyncReader(schemasByPath, listingsByPrefix, reader, resolverExecutor, permits);
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(glob), Map.of(glob, new HashMap<>(config)), future);
        return future.actionGet(30, TimeUnit.SECONDS);
    }

    private ExternalSourceResolver createResolverWithAsyncReader(
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, List<StorageEntry>> listingsByPrefix,
        FormatReader formatReader,
        Executor resolverExecutor,
        int permits
    ) {
        return createResolverWithAsyncReader(schemasByPath, listingsByPrefix, formatReader, resolverExecutor, permits, null);
    }

    private ExternalSourceResolver createResolverWithAsyncReader(
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, List<StorageEntry>> listingsByPrefix,
        FormatReader formatReader,
        Executor resolverExecutor,
        int permits,
        @Nullable ThreadContext threadContext
    ) {
        StubStorageProvider storageProvider = new StubStorageProvider(listingsByPrefix, schemasByPath);
        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of("parquet", ".parquet"));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", stubStorageProviderFactory(storageProvider));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of("parquet", (s, bf) -> formatReader);
            }
        };

        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceCapabilities capabilities = DataSourceCapabilities.build(plugins);
        DataSourceModule module = new DataSourceModule(
            plugins,
            capabilities,
            Settings.EMPTY,
            blockFactory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false
        );
        return new ExternalSourceResolver(resolverExecutor, module, Settings.EMPTY, null, null, permits, threadContext);
    }

    /**
     * A {@link FormatReader} whose {@link #metadataAsync} completes on a dedicated read pool (never on
     * the resolver executor passed to it), simulating a non-blocking footer read. It records the peak
     * number of concurrently in-flight reads. When a {@code gate} is supplied, each read blocks on it
     * until {@code permits} reads are concurrently in flight (the gate is released by the read that
     * first observes that level), which makes the observed peak deterministic; when {@code gate} is
     * {@code null} reads complete without rendezvous. A configured {@code failPath} fails that file's
     * read with an {@link IOException}.
     */
    private static class AsyncStubFormatReader implements NoConfigFormatReader {
        private final Map<String, List<DatasetField>> schemasByPath;
        private final ExecutorService readPool;
        private final CountDownLatch gate;
        private final int permits;
        private final String failPath;
        final AtomicInteger inFlight = new AtomicInteger();
        final AtomicInteger maxInFlight = new AtomicInteger();
        final AtomicInteger totalReads = new AtomicInteger();

        AsyncStubFormatReader(
            Map<String, List<DatasetField>> schemasByPath,
            ExecutorService readPool,
            CountDownLatch gate,
            int permits,
            String failPath
        ) {
            this.schemasByPath = schemasByPath;
            this.readPool = readPool;
            this.gate = gate;
            this.permits = permits;
            this.failPath = failPath;
        }

        @Override
        public void metadataAsync(StorageObject object, Executor executor, ActionListener<SourceMetadata> listener) {
            readPool.execute(() -> {
                String path = object.path().toString();
                if (path.equals(failPath)) {
                    listener.onFailure(new IOException("simulated read failure for " + path));
                    return;
                }
                try {
                    int cur = inFlight.incrementAndGet();
                    maxInFlight.accumulateAndGet(cur, Math::max);
                    totalReads.incrementAndGet();
                    if (gate != null) {
                        if (cur >= permits) {
                            gate.countDown();
                        }
                        gate.await(30, TimeUnit.SECONDS);
                    }
                    inFlight.decrementAndGet();
                    listener.onResponse(metadata(object));
                } catch (Exception e) {
                    listener.onFailure(e);
                }
            });
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            String path = object.path().toString();
            List<DatasetField> schema = schemasByPath.get(path);
            if (schema == null) {
                throw new IllegalArgumentException("No schema configured for path: " + path);
            }
            return new StubSourceMetadata(path, schema);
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
    }

    // ===== Stub implementations =====

    private static class StubFormatReader implements NoConfigFormatReader {
        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        private final Map<String, List<DatasetField>> schemasByPath;

        StubFormatReader(Map<String, List<DatasetField>> schemasByPath) {
            this.schemasByPath = schemasByPath;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            String path = object.path().toString();
            List<DatasetField> schema = schemasByPath.get(path);
            if (schema == null) {
                throw new IllegalArgumentException("No schema configured for path: " + path);
            }
            return new StubSourceMetadata(path, schema);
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
        public void close() {}
    }

    /**
     * Mints a distinct configured copy so {@link ExternalSourceResolver#formatConfigIdentity} has a
     * remint to close. Prototype and remint share the close counters.
     */
    private static final class RemintingStubFormatReader extends StubFormatReader {
        private final Map<String, List<DatasetField>> schemas;
        private final AtomicInteger prototypeCloses;
        private final AtomicInteger remintCloses;
        private final boolean remint;

        RemintingStubFormatReader(
            Map<String, List<DatasetField>> schemas,
            AtomicInteger prototypeCloses,
            AtomicInteger remintCloses,
            boolean remint
        ) {
            super(schemas);
            this.schemas = schemas;
            this.prototypeCloses = prototypeCloses;
            this.remintCloses = remintCloses;
            this.remint = remint;
        }

        @Override
        public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
            if (remint) {
                return Configured.empty(this);
            }
            return Configured.fromKnownSubset(
                new RemintingStubFormatReader(schemas, prototypeCloses, remintCloses, true),
                config,
                Set.of("schema_max_fields")
            );
        }

        @Override
        public void close() {
            (remint ? remintCloses : prototypeCloses).incrementAndGet();
        }
    }

    private static class StubSourceMetadata implements SourceMetadata {
        private final String location;
        private final List<DatasetField> schema;

        StubSourceMetadata(String location, List<DatasetField> schema) {
            this.location = location;
            this.schema = schema;
        }

        @Override
        public List<DatasetField> schema() {
            return schema;
        }

        @Override
        public String sourceType() {
            return "parquet";
        }

        @Override
        public String location() {
            return location;
        }
    }

    /**
     * A StubFormatReader that also returns per-file row counts as statistics.
     * Used to test the aggregated stats path in multi-file resolution.
     */
    private static class StubFormatReaderWithStats implements NoConfigFormatReader {
        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        private final Map<String, List<DatasetField>> schemasByPath;
        private final Map<String, Long> rowCountsByPath;
        private final AtomicInteger metadataReadCounter;

        StubFormatReaderWithStats(Map<String, List<DatasetField>> schemasByPath, Map<String, Long> rowCountsByPath) {
            this(schemasByPath, rowCountsByPath, null);
        }

        StubFormatReaderWithStats(
            Map<String, List<DatasetField>> schemasByPath,
            Map<String, Long> rowCountsByPath,
            AtomicInteger metadataReadCounter
        ) {
            this.schemasByPath = schemasByPath;
            this.rowCountsByPath = rowCountsByPath;
            this.metadataReadCounter = metadataReadCounter;
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            if (metadataReadCounter != null) {
                metadataReadCounter.incrementAndGet();
            }
            String path = object.path().toString();
            List<DatasetField> schema = schemasByPath.get(path);
            if (schema == null) {
                throw new IllegalArgumentException("No schema configured for path: " + path);
            }
            Long rowCount = rowCountsByPath.get(path);
            return new SourceMetadata() {
                @Override
                public List<DatasetField> schema() {
                    return schema;
                }

                @Override
                public String sourceType() {
                    return "parquet";
                }

                @Override
                public String location() {
                    return path;
                }

                @Override
                public Optional<SourceStatistics> statistics() {
                    if (rowCount == null) {
                        return Optional.empty();
                    }
                    return Optional.of(new SourceStatistics() {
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
                            return OptionalLong.of(1L);
                        }

                        @Override
                        public Optional<Map<String, ColumnStatistics>> columnStatistics() {
                            return columnsFor(path);
                        }
                    });
                }
            };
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
        public void close() {}

        /** Per-file column harvest. Empty by default so existing fixtures stay file-level counts only. */
        Optional<Map<String, SourceStatistics.ColumnStatistics>> columnsFor(String path) {
            return Optional.empty();
        }
    }

    private static class StubStorageProvider implements StorageProvider {
        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return null; // directory-aware listing is irrelevant to this test double
        }

        private final Map<String, List<StorageEntry>> listingsByPrefix;
        private final Map<String, List<DatasetField>> schemasByPath;
        // Non-null only when the wrapping provider wants to count metadata probes: it is passed to every
        // object so an object.lastModified() call (the single-file metadata probe) increments it.
        @Nullable
        private final AtomicInteger probeCount;

        StubStorageProvider(Map<String, List<StorageEntry>> listingsByPrefix, Map<String, List<DatasetField>> schemasByPath) {
            this(listingsByPrefix, schemasByPath, null);
        }

        StubStorageProvider(
            Map<String, List<StorageEntry>> listingsByPrefix,
            Map<String, List<DatasetField>> schemasByPath,
            @Nullable AtomicInteger probeCount
        ) {
            this.listingsByPrefix = listingsByPrefix;
            this.schemasByPath = schemasByPath;
            this.probeCount = probeCount;
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            return new StubStorageObject(path, 0, probeCount);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            return new StubStorageObject(path, length, probeCount);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            return new StubStorageObject(path, length, probeCount);
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            String prefixStr = prefix.toString();
            List<StorageEntry> entries = listingsByPrefix.getOrDefault(prefixStr, List.of());
            return new StorageIterator() {
                private final Iterator<StorageEntry> it = entries.iterator();

                @Override
                public boolean hasNext() {
                    return it.hasNext();
                }

                @Override
                public StorageEntry next() {
                    if (it.hasNext() == false) {
                        throw new NoSuchElementException();
                    }
                    return it.next();
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public boolean exists(StoragePath path) {
            return schemasByPath.containsKey(path.toString());
        }

        @Override
        public List<String> supportedSchemes() {
            return List.of("s3");
        }

        @Override
        public void close() {}
    }

    private static class StubStorageObject extends AbstractTestStorageObject {
        private final StoragePath path;
        private final long length;
        @Nullable
        private final AtomicInteger probeCount;

        StubStorageObject(StoragePath path) {
            this(path, 0, null);
        }

        StubStorageObject(StoragePath path, long length) {
            this(path, length, null);
        }

        StubStorageObject(StoragePath path, long length, @Nullable AtomicInteger probeCount) {
            this.path = path;
            this.length = length;
            this.probeCount = probeCount;
        }

        @Override
        public InputStream newStream() {
            return InputStream.nullInputStream();
        }

        @Override
        public InputStream newStream(long position, long length) {
            return InputStream.nullInputStream();
        }

        @Override
        public long length() {
            return length;
        }

        @Override
        public Instant lastModified() {
            // The single-file metadata probe is the one caller of lastModified() in the cacheable flow, so
            // counting it here isolates the probe from the schema-resolution object creation.
            if (probeCount != null) {
                probeCount.incrementAndGet();
            }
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
    }

    /**
     * Leaf object whose {@code newStream} is metered so inference bytes reach {@link ExternalPlanningIo}.
     */
    private static final class MeteredBytesStorageObject extends AbstractMeteredStorageObject {
        private final StoragePath path;
        private final byte[] payload;

        MeteredBytesStorageObject(StoragePath path, byte[] payload) {
            this.path = path;
            this.payload = payload;
        }

        @Override
        public StorageIdentity storageIdentity() {
            return StorageIdentity.unique();
        }

        @Override
        public InputStream newStream() {
            counters.addRequest(1L, 0L);
            return metered(new ByteArrayInputStream(payload));
        }

        @Override
        public InputStream newStream(long position, long length) {
            counters.addRequest(1L, 0L);
            int from = Math.toIntExact(position);
            int to = Math.toIntExact(Math.min(payload.length, position + length));
            return metered(new ByteArrayInputStream(payload, from, Math.max(0, to - from)));
        }

        @Override
        public long length() {
            return payload.length;
        }

        @Override
        public long knownLength() {
            // The bytes are in hand, as a listing entry's size is. A closed sample range must not look
            // longer than the object to the retry layer.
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
            return path;
        }
    }

    private static final class MeteredBytesStorageProvider implements StorageProvider {
        private final Map<String, List<StorageEntry>> listingsByPrefix;
        private final StoragePath path;
        private final byte[] payload;
        private final Map<String, byte[]> payloadsByPath;

        MeteredBytesStorageProvider(Map<String, List<StorageEntry>> listingsByPrefix, StoragePath path, byte[] payload) {
            this(listingsByPrefix, path, payload, Map.of());
        }

        /** Serves each of {@code payloadsByPath} under its own path, and {@code payload} under any other. */
        MeteredBytesStorageProvider(
            Map<String, List<StorageEntry>> listingsByPrefix,
            StoragePath path,
            byte[] payload,
            Map<String, byte[]> payloadsByPath
        ) {
            this.listingsByPrefix = listingsByPrefix;
            this.path = path;
            this.payload = payload;
            this.payloadsByPath = payloadsByPath;
        }

        private byte[] payloadOf(StoragePath requested) {
            return payloadsByPath.getOrDefault(requested.toString(), payload);
        }

        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return null;
        }

        @Override
        public StorageObject newObject(StoragePath requested) {
            return new MeteredBytesStorageObject(requested, payloadOf(requested));
        }

        @Override
        public StorageObject newObject(StoragePath requested, long length) {
            return new MeteredBytesStorageObject(requested, payloadOf(requested));
        }

        @Override
        public StorageObject newObject(StoragePath requested, long length, Instant lastModified) {
            return new MeteredBytesStorageObject(requested, payloadOf(requested));
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            List<StorageEntry> entries = listingsByPrefix.getOrDefault(prefix.toString(), List.of());
            return new StorageIterator() {
                private final Iterator<StorageEntry> it = entries.iterator();

                @Override
                public boolean hasNext() {
                    return it.hasNext();
                }

                @Override
                public StorageEntry next() {
                    if (it.hasNext() == false) {
                        throw new NoSuchElementException();
                    }
                    return it.next();
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public boolean exists(StoragePath requested) {
            return path.equals(requested) || payloadsByPath.containsKey(requested.toString());
        }

        @Override
        public List<String> supportedSchemes() {
            return List.of("s3");
        }

        @Override
        public void close() {}
    }

    /**
     * Wraps StubStorageProvider with counters for listObjects and metadata (newObject) calls
     * to verify that the cache eliminates redundant loader invocations.
     */
    private static class CountingStorageProvider implements StorageProvider {
        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return null; // directory-aware listing is irrelevant to this test double
        }

        final AtomicInteger listCallCount = new AtomicInteger();
        final AtomicInteger schemaCallCount = new AtomicInteger();
        // Counts the single-file metadata probe. Incremented by the object's lastModified() (the one caller
        // of it in the cacheable flow), so it isolates the metadata probe from the schema-resolution object
        // creation that also calls newObject. With the metadata interval set short below, this counts one per
        // resolve rather than one across repeated resolves.
        final AtomicInteger metadataProbeCount = new AtomicInteger();
        private final StubStorageProvider delegate;

        CountingStorageProvider(Map<String, List<StorageEntry>> listingsByPrefix, Map<String, List<DatasetField>> schemasByPath) {
            this.delegate = new StubStorageProvider(listingsByPrefix, schemasByPath, metadataProbeCount);
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            schemaCallCount.incrementAndGet();
            return delegate.newObject(path);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            // Listing-hinted construction is a schema-object creation too (the async multi-file path
            // now builds the object from listing length/mtime instead of a bare newObject + exists()).
            schemaCallCount.incrementAndGet();
            return delegate.newObject(path, length);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            schemaCallCount.incrementAndGet();
            return delegate.newObject(path, length, lastModified);
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            listCallCount.incrementAndGet();
            return delegate.listObjects(prefix, recursive);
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
        public void close() {
            delegate.close();
        }
    }

    /**
     * StorageProvider whose metadata read can be refused part-way through a test, modelling a storage-side
     * change behind an unchanged configuration: object construction still succeeds, and the read of the
     * object's length and modification time fails with {@link Condition#ACCESS_DENIED}.
     */
    private static class RevocableStorageProvider implements StorageProvider {
        final AtomicBoolean readRevoked = new AtomicBoolean();
        final AtomicInteger metadataProbeCount = new AtomicInteger();
        private final StubStorageProvider delegate;

        private final Condition condition;

        RevocableStorageProvider(Map<String, List<DatasetField>> schemasByPath) {
            this(schemasByPath, Condition.ACCESS_DENIED);
        }

        RevocableStorageProvider(Map<String, List<DatasetField>> schemasByPath, Condition condition) {
            this.delegate = new StubStorageProvider(Map.of(), schemasByPath, metadataProbeCount);
            this.condition = condition;
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            return new RevocableStorageObject(path, 0, metadataProbeCount, readRevoked, condition);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            return new RevocableStorageObject(path, length, metadataProbeCount, readRevoked, condition);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            return new RevocableStorageObject(path, length, metadataProbeCount, readRevoked, condition);
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            return delegate.listObjects(prefix, recursive);
        }

        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return null; // directory-aware listing is irrelevant to this test double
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
        public void close() {
            delegate.close();
        }
    }

    /**
     * A provider whose objects report no modification time, as gRPC/Flight and the GCS and Azure fixtures do.
     * Only {@code newObject(StoragePath)} is overridden, because that is the overload the read-access probe uses.
     */
    private static class NoModificationTimeStorageProvider extends CountingStorageProvider {
        NoModificationTimeStorageProvider(Map<String, List<DatasetField>> schemasByPath) {
            super(Map.of(), schemasByPath);
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            return new NoModificationTimeStorageObject(path, 1024L, metadataProbeCount);
        }
    }

    /** The object half of {@link NoModificationTimeStorageProvider}. */
    private static final class NoModificationTimeStorageObject extends StubStorageObject {
        NoModificationTimeStorageObject(StoragePath path, long length, AtomicInteger probeCount) {
            super(path, length, probeCount);
        }

        @Override
        public Instant lastModified() {
            return null;
        }
    }

    /** The object half of {@link RevocableStorageProvider}. */
    private static class RevocableStorageObject extends StubStorageObject {
        private final AtomicBoolean readRevoked;
        private final Condition condition;

        RevocableStorageObject(StoragePath path, long length, AtomicInteger probeCount, AtomicBoolean readRevoked, Condition condition) {
            super(path, length, probeCount);
            this.readRevoked = readRevoked;
            this.condition = condition;
        }

        /**
         * Denies at BOTH accessors, deliberately: the metadata read takes {@code length()} first, so refusing
         * only {@code lastModified()} would pass on argument evaluation order rather than on the behaviour.
         */
        @Override
        public long length() {
            refuseIfRevoked();
            return super.length();
        }

        @Override
        public Instant lastModified() {
            refuseIfRevoked();
            return super.lastModified();
        }

        private void refuseIfRevoked() {
            if (readRevoked.get()) {
                throw new ExternalClientException(condition, path(), "", "");
            }
        }
    }

    /**
     * StorageProvider whose objects return null for lastModified(), reproducing the
     * conditions that caused #147371 (GCS/Azure fixtures, gRPC/Flight).
     */
    private static class NullMtimeStorageProvider implements StorageProvider {
        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return null; // directory-aware listing is irrelevant to this test double
        }

        private final StubStorageProvider delegate;

        NullMtimeStorageProvider(Map<String, List<DatasetField>> schemasByPath) {
            this.delegate = new StubStorageProvider(Map.of(), schemasByPath);
        }

        @Override
        public StorageObject newObject(StoragePath path) {
            return new StubStorageObject(path) {
                @Override
                public Instant lastModified() {
                    return null;
                }
            };
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            return delegate.newObject(path, length);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            return delegate.newObject(path, length, lastModified);
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            return delegate.listObjects(prefix, recursive);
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
        public void close() {
            delegate.close();
        }
    }

    /**
     * {@code mapResolveFailure} is where a resolution failure's status is decided: a buried
     * {@link IllegalArgumentException} is recovered and returned untouched (400); everything else is delegated to
     * {@link ExternalFailures#classify} (IOExceptions become 400, invariant breaks stay 500). So a glob that trips the
     * discovery cap, which is the user having asked for too much, came back as a server fault for as long as the cap
     * threw a {@code QlIllegalArgumentException}: not an {@code IllegalArgumentException}, therefore the default arm,
     * therefore 500.
     *
     * <p>The assertion is at {@code resolve}, not at {@code GlobExpander}: the throw site was already covered by
     * {@code GlobExpanderTests} while this frame -- the one that actually picks the status -- was not, and a test
     * that only re-checks the throw site cannot tell the two outcomes apart.
     */
    public void testGlobDiscoveryCapEscapesResolutionAsClientError() {
        String prefix = "s3://bucket/data/";
        List<StorageEntry> listing = new ArrayList<>();
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        for (int i = 0; i < 5; i++) {
            String path = prefix + "part-" + i + ".parquet";
            listing.add(entry(path, 100));
            schemasByPath.put(path, List.of(attr("x", DataType.INTEGER)));
        }
        ExternalSourceResolver resolver = createResolver(
            schemasByPath,
            Map.of(prefix, listing),
            Settings.builder().put(ExternalSourceSettings.MAX_DISCOVERED_FILES.getKey(), 2).build()
        );

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(prefix + "*.parquet"), Map.of(), future);

        Exception e = expectThrows(Exception.class, future::actionGet);
        assertEquals("too wide a glob is the caller's mistake, not a server fault", RestStatus.BAD_REQUEST, ExceptionsHelper.status(e));
        assertThat(e.getMessage(), containsString("discovered too many files"));
        assertThat(e.getMessage(), containsString("esql.external.max_discovered_files"));
    }

    /**
     * Production wires the listing caps through {@link ClusterSettings#initializeAndWatchIfRegistered} in
     * {@code EsqlPlugin} and into the resolver as {@link IntSupplier}s. {@code clusterService.getSettings()} is
     * the yml snapshot and would freeze the constructor-time value; this test is the proof the resolver itself
     * moves: same instance, {@link ClusterSettings#applySettings}, a glob that fails at 2 succeeds at 10.
     */
    public void testDiscoveryCapsTrackClusterSettingsOnSameResolver() {
        String prefix = "s3://bucket/data/";
        List<StorageEntry> listing = new ArrayList<>();
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        for (int i = 0; i < 5; i++) {
            String path = prefix + "part-" + i + ".parquet";
            listing.add(entry(path, 100));
            schemasByPath.put(path, List.of(attr("x", DataType.INTEGER)));
        }

        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, Set.copyOf(Federation.settings(true)));
        AtomicInteger maxDiscoveredFiles = new AtomicInteger();
        AtomicInteger maxGlobExpansion = new AtomicInteger();
        AtomicInteger maxListedObjects = new AtomicInteger();
        clusterSettings.initializeAndWatchIfRegistered(ExternalSourceSettings.MAX_DISCOVERED_FILES, maxDiscoveredFiles::set);
        clusterSettings.initializeAndWatchIfRegistered(ExternalSourceSettings.MAX_GLOB_EXPANSION, maxGlobExpansion::set);
        clusterSettings.initializeAndWatchIfRegistered(ExternalSourceSettings.MAX_LISTED_OBJECTS, maxListedObjects::set);

        ExternalSourceResolver resolver = createResolver(
            schemasByPath,
            Map.of(prefix, listing),
            Settings.EMPTY,
            maxDiscoveredFiles::get,
            maxGlobExpansion::get,
            maxListedObjects::get
        );

        clusterSettings.applySettings(Settings.builder().put(ExternalSourceSettings.MAX_DISCOVERED_FILES.getKey(), 2).build());
        PlainActionFuture<ExternalSourceResolution> fail = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(prefix + "*.parquet"), Map.of(), fail);
        Exception e = expectThrows(Exception.class, fail::actionGet);
        assertThat(e.getMessage(), containsString("esql.external.max_discovered_files"));

        clusterSettings.applySettings(Settings.builder().put(ExternalSourceSettings.MAX_DISCOVERED_FILES.getKey(), 10).build());
        PlainActionFuture<ExternalSourceResolution> ok = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(prefix + "*.parquet"), Map.of(), ok);
        assertEquals(5, soleResolvedSource(ok.actionGet(), prefix + "*.parquet").fileList().fileCount());
    }

    /**
     * Listing cache keys omit the caps so a raise still hits. A later drop must not serve a FileList
     * that would have been rejected at expand time; {@code cachedListing} re-checks the live kept-files
     * cap on hit.
     */
    public void testCachedListingRespectsLoweredDiscoveredFilesCap() {
        String prefix = "s3://bucket/data/";
        List<StorageEntry> listing = new ArrayList<>();
        Map<String, List<DatasetField>> schemasByPath = new HashMap<>();
        for (int i = 0; i < 5; i++) {
            String path = prefix + "part-" + i + ".parquet";
            listing.add(entry(path, 100));
            schemasByPath.put(path, List.of(attr("x", DataType.INTEGER)));
        }

        ClusterSettings clusterSettings = new ClusterSettings(Settings.EMPTY, Set.copyOf(Federation.settings(true)));
        AtomicInteger maxDiscoveredFiles = new AtomicInteger();
        clusterSettings.initializeAndWatchIfRegistered(ExternalSourceSettings.MAX_DISCOVERED_FILES, maxDiscoveredFiles::set);
        clusterSettings.applySettings(Settings.builder().put(ExternalSourceSettings.MAX_DISCOVERED_FILES.getKey(), 10).build());

        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver resolver = createResolver(
                schemasByPath,
                Map.of(prefix, listing),
                Settings.EMPTY,
                maxDiscoveredFiles::get,
                null,
                null,
                cacheService
            );

            PlainActionFuture<ExternalSourceResolution> warm = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(prefix + "*.parquet"), Map.of(), warm);
            assertEquals(5, soleResolvedSource(warm.actionGet(), prefix + "*.parquet").fileList().fileCount());

            clusterSettings.applySettings(Settings.builder().put(ExternalSourceSettings.MAX_DISCOVERED_FILES.getKey(), 2).build());
            PlainActionFuture<ExternalSourceResolution> fail = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(prefix + "*.parquet"), Map.of(), fail);
            Exception e = expectThrows(Exception.class, fail::actionGet);
            assertThat(e.getMessage(), containsString("esql.external.max_discovered_files"));
        }
    }

    /**
     * The same {@code mapResolveFailure} contract for the other end of the config surface: a per-query reader
     * setting the reader itself rejects. {@code FileSourceFactory.validateConfig} runs the reader's own parser
     * OUTSIDE the factory loop's try (deliberately -- a config error must not be retried against the next factory),
     * so the reader's exception escapes {@code resolveSingleSource} raw and its type alone decides 400 versus 500.
     *
     * <p>Wired with the REAL {@code CsvFormatReader}/{@code NdJsonFormatReader}, not a stub: a stub would accept
     * whatever the test fed it and prove nothing about the parser that ships. Both readers, because each owns its
     * own copy of the bound check.
     */
    public void testReaderSettingRejectionEscapesResolutionAsClientError() {
        for (String[] format : List.of(new String[] { "csv", ".csv" }, new String[] { "ndjson", ".ndjson" })) {
            String path = "s3://bucket/data/file" + format[1];
            ExternalSourceResolver resolver = createResolverWithRealTextReaders(
                Map.of(path, List.of(attr("x", DataType.INTEGER))),
                format[0],
                format[1]
            );

            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(path), Map.of(path, Map.of("schema_sample_size", "0")), future);

            Exception e = expectThrows(Exception.class, future::actionGet);
            assertEquals(
                "format [" + format[0] + "]: a rejected reader setting is a client error",
                RestStatus.BAD_REQUEST,
                ExceptionsHelper.status(e)
            );
            assertThat(e.getMessage(), containsString("schema_sample_size must be positive"));
        }
    }

    /**
     * The resolver is constructed before {@code PlanExecutor.esql} binds the
     * reservation. A ctor-time planning-I/O capture is null; the holder must be resolved when each
     * metadata-read task runs.
     */
    public void testPlanningIoBoundAfterConstructionCountsInferenceBytes() throws Exception {
        assertPlanningIoCountsInferenceBytes(EsExecutors.DIRECT_EXECUTOR_SERVICE);
    }

    /**
     * Same as {@link #testPlanningIoBoundAfterConstructionCountsInferenceBytes} but metadata
     * completion runs on a non-ES thread, so the pin (not the calling ThreadLocal) must carry
     * the holder.
     */
    public void testPlanningIoBoundAfterConstructionCountsInferenceBytesOnAsyncThread() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            assertPlanningIoCountsInferenceBytes(executor);
        } finally {
            terminate(executor);
        }
    }

    private void assertPlanningIoCountsInferenceBytes(ExecutorService executor) throws Exception {
        byte[] payload = "{\"n\":1}\n{\"n\":2}\n{\"n\":3}\n".getBytes(StandardCharsets.UTF_8);
        String path = "s3://bucket/data/events.ndjson";
        ExternalSourceResolver resolver = createMeteredNdjsonResolver(path, payload, executor);
        assertNull("ctor must not see a reservation", ExternalPlanningIo.current());

        ExternalPlanningReservation reservation = new ExternalPlanningReservation(NoopCircuitBreaker.INSTANCE);
        resolver.planning(reservation);

        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(path), Map.of(), future);
        ExternalSourceResolution resolution = future.actionGet(30, TimeUnit.SECONDS);
        assertNotNull(soleResolvedSource(resolution, path));
        assertThat(
            "inference GET must land in the reservation installed after construction",
            reservation.planningIo().bytesRead(),
            greaterThan(0L)
        );
        assertThat(reservation.planningIo().requestCount(), greaterThan(0L));
    }

    private ExternalSourceResolver createMeteredNdjsonResolver(String path, byte[] payload, ExecutorService executor) {
        StoragePath storagePath = StoragePath.of(path);
        String prefix = storagePath.patternPrefix().toString();
        Map<String, List<StorageEntry>> listings = Map.of(prefix, List.of(new StorageEntry(storagePath, payload.length, Instant.EPOCH)));
        StorageProvider storageProvider = new MeteredBytesStorageProvider(listings, storagePath, payload);
        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of("ndjson", ".ndjson"));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", stubStorageProviderFactory(storageProvider));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of("ndjson", (s, bf) -> new NdJsonFormatReader(s, bf, null));
            }
        };
        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceModule module = new DataSourceModule(
            plugins,
            DataSourceCapabilities.build(plugins),
            Settings.EMPTY,
            blockFactory,
            executor,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false
        );
        return new ExternalSourceResolver(executor, module);
    }

    /** The share only moves when the file count crosses a power of two, so repartitioned listings keep their keys. */
    public void testSchemaSampleShareIsTheNextPowerOfTwo() {
        assertEquals(1, ExternalSourceResolver.schemaSampleShare(0));
        assertEquals(1, ExternalSourceResolver.schemaSampleShare(1));
        assertEquals(2, ExternalSourceResolver.schemaSampleShare(2));
        assertEquals(4, ExternalSourceResolver.schemaSampleShare(3));
        assertEquals(4, ExternalSourceResolver.schemaSampleShare(4));
        assertEquals(8, ExternalSourceResolver.schemaSampleShare(5));
        // No overflow clamp is needed: MAX_DISCOVERED_FILES caps a resolved listing at 10,000,000 files.
        assertEquals(1 << 20, ExternalSourceResolver.schemaSampleShare(1_000_000));
        assertEquals(1 << 24, ExternalSourceResolver.schemaSampleShare(10_000_000));
    }

    /**
     * Reconciling reads every file, so a full sample from each would have planning read the whole
     * dataset when files are small. Each file contributes its share of {@code schema_sample_size} instead, while
     * {@code first_file_wins} still reads its one file in full.
     */
    public void testReconcilingStrategiesShareTheSchemaSampleAcrossFiles() {
        Map<String, byte[]> files = new LinkedHashMap<>();
        for (int i = 0; i < 3; i++) {
            files.put("s3://bucket/data/f" + i + ".csv", csvRows(1_000, -1));
        }
        for (FormatReader.SchemaResolution strategy : FormatReader.SchemaResolution.values()) {
            ExternalSourceResolution resolution = resolveCsvGlob(createMeteredCsvResolver(files, null), "s3://bucket/data/*.csv", strategy);
            int expected = strategy == FormatReader.SchemaResolution.FIRST_FILE_WINS ? 800 : 800 / 4;
            assertEquals("[" + strategy + "]", expected, soleResolvedSource(resolution, "s3://bucket/data/*.csv").metadata().sampleRows());
        }
    }

    /**
     * The share bounds how deep each file is sampled, not which files reconcile: a wider type inside the share still
     * widens the dataset under {@code union_by_name} and is still refused under {@code strict}, while one past it goes
     * unseen at planning, as it would under a smaller {@code schema_sample_size}.
     */
    public void testReconcilingStrategiesSeeTypeChangesWithinTheSharedSample() {
        Map<String, byte[]> files = new LinkedHashMap<>();
        files.put("s3://bucket/data/f0.csv", csvRows(1_000, -1));
        files.put("s3://bucket/data/f1.csv", csvRows(1_000, 300));
        files.put("s3://bucket/data/f2.csv", csvRows(1_000, 500));
        String within = "s3://bucket/data/{f0,f1}.csv";
        String past = "s3://bucket/data/{f0,f2}.csv";
        ExternalSourceResolver resolver = createMeteredCsvResolver(files, null);

        FormatReader.SchemaResolution union = FormatReader.SchemaResolution.UNION_BY_NAME;
        assertEquals(DataType.LONG, columnType(resolveCsvGlob(resolver, within, union), within, "n"));
        assertEquals(DataType.INTEGER, columnType(resolveCsvGlob(resolver, past, union), past, "n"));

        FormatReader.SchemaResolution strict = FormatReader.SchemaResolution.STRICT;
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> resolveCsvGlob(resolver, within, strict));
        assertThat(e.getMessage(), containsString("column [n] is [long]"));
        assertEquals(DataType.INTEGER, columnType(resolveCsvGlob(resolver, past, strict), past, "n"));
    }

    /**
     * A schema inferred from a shared sample is keyed by its effective depth: a listing sampling less from each file
     * must not be served the deeper sample cached for another listing, nor the reverse, though both cover the same
     * file at the same mtime.
     */
    public void testSchemaInferredFromAShareIsCachedPerEffectiveDepth() {
        Map<String, byte[]> files = new LinkedHashMap<>();
        for (int i = 0; i < 4; i++) {
            files.put("s3://bucket/data/f" + i + ".csv", csvRows(1_000, -1));
        }
        String pair = "s3://bucket/data/{f0,f1}.csv";
        String all = "s3://bucket/data/*.csv";
        FormatReader.SchemaResolution strategy = FormatReader.SchemaResolution.UNION_BY_NAME;
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver resolver = createMeteredCsvResolver(files, cacheService);

            assertEquals(400, soleResolvedSource(resolveCsvGlob(resolver, pair, strategy), pair).metadata().sampleRows());
            assertEquals(200, soleResolvedSource(resolveCsvGlob(resolver, all, strategy), all).metadata().sampleRows());
            ExternalPlanningReservation reservation = new ExternalPlanningReservation(NoopCircuitBreaker.INSTANCE);
            resolver.planning(reservation);
            assertEquals(400, soleResolvedSource(resolveCsvGlob(resolver, pair, strategy), pair).metadata().sampleRows());
            assertEquals("the share-2 entries must still be cached", 0L, reservation.planningIo().bytesRead());
        }
    }

    /**
     * Different file-count shares that produce the same effective sample depth use the same cache key. Once the
     * 100-row floor is reached, crossing another power-of-two boundary must read only newly listed files.
     */
    public void testSchemaSampleCacheKeyStabilizesAtTheFloor() {
        Map<String, byte[]> files = new LinkedHashMap<>();
        for (int i = 0; i < 17; i++) {
            files.put("s3://bucket/data/f" + i + ".csv", csvRows(1_000, -1));
        }
        String firstNine = csvBraceGlob(9);
        String allSeventeen = csvBraceGlob(17);
        FormatReader.SchemaResolution strategy = FormatReader.SchemaResolution.UNION_BY_NAME;
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver resolver = createMeteredCsvResolver(files, cacheService);

            long nineFiles = planningBytesRead(resolver, firstNine, strategy, 800);
            long eightNewFiles = planningBytesRead(resolver, allSeventeen, strategy, 800);
            assertThat(nineFiles, greaterThan(0L));
            assertThat("the nine shared files keep their floor-sized cache entries", eightNewFiles, lessThan(nineFiles));
        }
    }

    /**
     * A reader whose configured sample is already within its share samples the same either way, so its entries keep
     * the unshared key: a listing that grows past a power of two re-reads only the files it added.
     */
    public void testAReaderThatDoesNotNarrowKeepsItsEntriesAcrossShares() {
        Map<String, byte[]> files = new LinkedHashMap<>();
        for (int i = 0; i < 4; i++) {
            files.put("s3://bucket/data/f" + i + ".csv", csvRows(1_000, -1));
        }
        FormatReader.SchemaResolution strategy = FormatReader.SchemaResolution.UNION_BY_NAME;
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            ExternalSourceResolver resolver = createMeteredCsvResolver(files, cacheService);

            long pair = planningBytesRead(resolver, "s3://bucket/data/{f0,f1}.csv", strategy, 50);
            long all = planningBytesRead(resolver, "s3://bucket/data/*.csv", strategy, 50);
            assertThat(pair, greaterThan(0L));
            assertEquals("only the two files the pair did not cover are read", pair, all);
        }
    }

    /**
     * The cost the share exists for: reconciling many files reads a fraction of each, where it used to read each
     * up to the whole sample.
     */
    public void testReconcilingManyFilesReadsAFractionOfEach() {
        byte[] payload = csvRows(40_000, -1);
        Map<String, byte[]> files = new LinkedHashMap<>();
        for (int i = 0; i < 8; i++) {
            files.put("s3://bucket/data/f" + i + ".csv", payload);
        }
        ExternalSourceResolver resolver = createMeteredCsvResolver(files, null);

        long read = planningBytesRead(resolver, "s3://bucket/data/*.csv", FormatReader.SchemaResolution.UNION_BY_NAME, 40_000);
        assertThat(read, lessThan(files.size() * (long) payload.length / 2));
    }

    /**
     * The listing shape: far more files than the sample has floor-sized shares, each file longer
     * than the floor but shorter than the sample. Every file is sampled for the floor and no more, so planning reads
     * {@code files x floor} rows: more than one sample, and a fraction of the dataset, where it used to read all of it.
     */
    public void testReconcilingManyFilesSamplesTheFloorFromEachAndNoMore() {
        int floor = FormatReader.MIN_SHARED_SCHEMA_SAMPLE_SIZE;
        int sampleSize = 40_000;
        // Past this many files every share is the floor: the smallest power of two not below it leaves fewer than
        // 100 rows per file (40,000 / 512 rounds up to 79), as the issue's 3,264 files did.
        int fileCount = 512;
        assertThat(Math.ceilDiv(sampleSize, ExternalSourceResolver.schemaSampleShare(fileCount)), lessThan(floor));
        Map<String, byte[]> files = new LinkedHashMap<>();
        long rowsInDataset = 0;
        for (int i = 0; i < fileCount; i++) {
            int rows = randomIntBetween(floor + 1, 1_000);
            rowsInDataset += rows;
            files.put("s3://bucket/data/f" + i + ".csv", csvRows(rows, -1));
        }
        List<Integer> sampledRowsPerFile = Collections.synchronizedList(new ArrayList<>());
        ExternalSourceResolver resolver = createMeteredCsvResolver(
            files,
            null,
            reader -> new SampleRowsRecordingFormatReader(reader, sampledRowsPerFile)
        );

        resolveCsvGlob(resolver, "s3://bucket/data/*.csv", FormatReader.SchemaResolution.UNION_BY_NAME, sampleSize);

        assertEquals("every file is sampled", fileCount, sampledRowsPerFile.size());
        long sampledRows = sampledRowsPerFile.stream().mapToLong(Integer::longValue).sum();
        assertThat(sampledRows, lessThanOrEqualTo((long) fileCount * floor));
        assertThat("the floor, not the sample, is what bounds a wide listing", sampledRows, greaterThan((long) sampleSize));
        assertThat(sampledRows, lessThan(rowsInDataset / 2));
    }

    /**
     * Forwards to a text reader, recording how many rows each file's schema inference sampled. Only the planning-side
     * surface the resolver reaches is forwarded: configuring, sharing the sample, and reading the metadata.
     */
    private static final class SampleRowsRecordingFormatReader implements FormatReader {
        private final FormatReader inner;
        private final List<Integer> sampledRowsPerFile;
        @Nullable
        private final List<Integer> observedShares;

        SampleRowsRecordingFormatReader(FormatReader inner, List<Integer> sampledRowsPerFile) {
            this(inner, sampledRowsPerFile, null);
        }

        SampleRowsRecordingFormatReader(FormatReader inner, List<Integer> sampledRowsPerFile, @Nullable List<Integer> observedShares) {
            this.inner = inner;
            this.sampledRowsPerFile = sampledRowsPerFile;
            this.observedShares = observedShares;
        }

        private FormatReader rewrap(FormatReader configured) {
            return configured == inner ? this : new SampleRowsRecordingFormatReader(configured, sampledRowsPerFile, observedShares);
        }

        @Override
        public SourceMetadata metadata(StorageObject object) throws IOException {
            SourceMetadata metadata = inner.metadata(object);
            sampledRowsPerFile.add(metadata.sampleRows());
            return metadata;
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            return inner.read(object, context);
        }

        @Override
        public String formatName() {
            return inner.formatName();
        }

        @Override
        public List<String> fileExtensions() {
            return inner.fileExtensions();
        }

        @Override
        public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
            Configured<FormatReader> configured = inner.withConfigTrackingConsumedKeys(config);
            return new Configured<>(
                rewrap(configured.value()),
                configured.consumedKeys(),
                configured.identity(),
                configured.secretIdentity()
            );
        }

        @Override
        public FormatReader withSchemaSampleShare(int files) {
            if (observedShares != null) {
                observedShares.add(files);
            }
            return rewrap(inner.withSchemaSampleShare(files));
        }

        @Override
        public int schemaSampleSize() {
            return inner.schemaSampleSize();
        }

        @Override
        public AggregatePushdownSupport aggregatePushdownSupport() {
            return inner.aggregatePushdownSupport();
        }

        @Override
        public ErrorPolicy defaultErrorPolicy() {
            return inner.defaultErrorPolicy();
        }

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return inner.rowPositionStrategy();
        }

        @Override
        public void close() throws IOException {
            inner.close();
        }
    }

    private static long planningBytesRead(
        ExternalSourceResolver resolver,
        String glob,
        FormatReader.SchemaResolution strategy,
        int schemaSampleSize
    ) {
        ExternalPlanningReservation reservation = new ExternalPlanningReservation(NoopCircuitBreaker.INSTANCE);
        resolver.planning(reservation);
        resolveCsvGlob(resolver, glob, strategy, schemaSampleSize);
        return reservation.planningIo().bytesRead();
    }

    private static DataType columnType(ExternalSourceResolution resolution, String path, String column) {
        return soleResolvedSource(resolution, path).metadata()
            .schema()
            .stream()
            .filter(a -> a.name().equals(column))
            .findFirst()
            .orElseThrow()
            .dataType();
    }

    /** {@code rows} rows of {@code id,n}, all integers but for a long in row {@code longRow} (none if negative). */
    private static byte[] csvRows(int rows, int longRow) {
        StringBuilder csv = new StringBuilder("id,n\n");
        for (int i = 0; i < rows; i++) {
            csv.append(i).append(',').append(i == longRow ? 3_000_000_000L : i).append('\n');
        }
        return csv.toString().getBytes(StandardCharsets.UTF_8);
    }

    /** {@code rows} rows of {@code id,val}, numeric except for text on {@code textRow} (none if negative). */
    private static byte[] csvRowsWithTextRow(int rows, int textRow) {
        StringBuilder csv = new StringBuilder("id,val\n");
        for (int i = 0; i < rows; i++) {
            csv.append(i).append(',').append(i == textRow ? "late_text" : Integer.toString(i)).append('\n');
        }
        return csv.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static String csvBraceGlob(int fileCount) {
        StringBuilder glob = new StringBuilder("s3://bucket/data/{");
        for (int i = 0; i < fileCount; i++) {
            if (i > 0) {
                glob.append(',');
            }
            glob.append('f').append(i);
        }
        return glob.append("}.csv").toString();
    }

    private static ExternalSourceResolution resolveCsvGlob(
        ExternalSourceResolver resolver,
        String glob,
        FormatReader.SchemaResolution strategy
    ) {
        return resolveCsvGlob(resolver, glob, strategy, 800);
    }

    private static ExternalSourceResolution resolveCsvGlob(
        ExternalSourceResolver resolver,
        String glob,
        FormatReader.SchemaResolution strategy,
        int schemaSampleSize
    ) {
        Map<String, Object> config = new HashMap<>(configFor(strategy));
        config.put("schema_sample_size", schemaSampleSize);
        PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
        resolvePaths(resolver, List.of(glob), Map.of(glob, config), future);
        return future.actionGet();
    }

    /** A resolver over in-memory {@code .csv} objects under {@code s3://bucket/data/}, read by the real CSV reader. */
    private ExternalSourceResolver createMeteredCsvResolver(Map<String, byte[]> files, @Nullable ExternalSourceCacheService cacheService) {
        return createMeteredCsvResolver(files, cacheService, UnaryOperator.identity());
    }

    /** As above, with the registered CSV reader passed through {@code readerWrapper}, so a test can observe its calls. */
    private ExternalSourceResolver createMeteredCsvResolver(
        Map<String, byte[]> files,
        @Nullable ExternalSourceCacheService cacheService,
        UnaryOperator<FormatReader> readerWrapper
    ) {
        List<StorageEntry> listing = new ArrayList<>();
        files.forEach((path, bytes) -> listing.add(new StorageEntry(StoragePath.of(path), bytes.length, Instant.EPOCH)));
        StorageProvider storageProvider = new MeteredBytesStorageProvider(
            Map.of("s3://bucket/data/", listing),
            StoragePath.of("s3://bucket/data/"),
            new byte[0],
            files
        );
        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of("csv", ".csv", Set.of("schema_sample_size")));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", stubStorageProviderFactory(storageProvider));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of("csv", (s, bf) -> readerWrapper.apply(new CsvFormatReader(bf, "csv", List.of(".csv"))));
            }
        };
        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceModule module = new DataSourceModule(
            plugins,
            DataSourceCapabilities.build(plugins),
            Settings.EMPTY,
            blockFactory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false
        );
        return new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module, Settings.EMPTY, cacheService);
    }

    /**
     * A resolver whose single registered format is one of the real text readers, so a per-query reader setting is
     * parsed by production code. Storage is still stubbed -- the rejection happens in {@code validateConfig}, before
     * any byte is read, so no real object is needed.
     */
    private ExternalSourceResolver createResolverWithRealTextReaders(
        Map<String, List<DatasetField>> schemasByPath,
        String formatName,
        String extension
    ) {
        StubStorageProvider storageProvider = new StubStorageProvider(Map.of(), schemasByPath);
        FormatReaderFactory readerFactory = "csv".equals(formatName)
            ? (s, bf) -> new CsvFormatReader(bf, "csv", List.of(".csv"))
            : (s, bf) -> new NdJsonFormatReader(s, bf, null);

        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of(formatName, extension, Set.of("schema_sample_size")));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", stubStorageProviderFactory(storageProvider));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of(formatName, readerFactory);
            }
        };

        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceModule module = new DataSourceModule(
            plugins,
            DataSourceCapabilities.build(plugins),
            Settings.EMPTY,
            blockFactory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false
        );
        return new ExternalSourceResolver(EsExecutors.DIRECT_EXECUTOR_SERVICE, module);
    }

    private ExternalSourceResolver createResolver(
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, List<StorageEntry>> listingsByPrefix,
        Settings settings
    ) {
        return createResolver(schemasByPath, listingsByPrefix, settings, null, null, null);
    }

    private ExternalSourceResolver createResolver(
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, List<StorageEntry>> listingsByPrefix,
        Settings settings,
        @Nullable IntSupplier maxDiscoveredFiles,
        @Nullable IntSupplier maxGlobExpansion,
        @Nullable IntSupplier maxListedObjects
    ) {
        return createResolver(schemasByPath, listingsByPrefix, settings, maxDiscoveredFiles, maxGlobExpansion, maxListedObjects, null);
    }

    private ExternalSourceResolver createResolver(
        Map<String, List<DatasetField>> schemasByPath,
        Map<String, List<StorageEntry>> listingsByPrefix,
        Settings settings,
        @Nullable IntSupplier maxDiscoveredFiles,
        @Nullable IntSupplier maxGlobExpansion,
        @Nullable IntSupplier maxListedObjects,
        @Nullable ExternalSourceCacheService cacheService
    ) {
        StubFormatReader formatReader = new StubFormatReader(schemasByPath);
        StubStorageProvider storageProvider = new StubStorageProvider(listingsByPrefix, schemasByPath);

        DataSourcePlugin plugin = new DataSourcePlugin() {
            @Override
            public Set<String> supportedSchemes() {
                return Set.of("s3");
            }

            @Override
            public Set<FormatSpec> formatSpecs() {
                return Set.of(FormatSpec.of("parquet", ".parquet"));
            }

            @Override
            public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                return Map.of("s3", stubStorageProviderFactory(storageProvider));
            }

            @Override
            public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                return Map.of("parquet", (s, bf) -> formatReader);
            }
        };

        List<DataSourcePlugin> plugins = List.of(plugin);
        DataSourceCapabilities capabilities = DataSourceCapabilities.build(plugins);
        DataSourceModule module = new DataSourceModule(
            plugins,
            capabilities,
            settings,
            blockFactory,
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            new DataSourceCredentials(ENCRYPTION_SERVICE),
            () -> false
        );

        return new ExternalSourceResolver(
            EsExecutors.DIRECT_EXECUTOR_SERVICE,
            module,
            settings,
            cacheService,
            null,
            ExternalSourceResolver.DEFAULT_METADATA_READ_CONCURRENCY,
            null,
            maxDiscoveredFiles,
            maxGlobExpansion,
            maxListedObjects
        );
    }

    /**
     * A comma-separated list can name the same file twice, and the scan reads it twice — it enumerates the listing by
     * position. The warm aggregate must agree: folding one copy per unique path returns a different number for the
     * same query depending only on cache state.
     */
    public void testDuplicateListingPathFoldsOncePerPosition() {
        StoragePath path = StoragePath.of("file:///tmp/hits.csv");
        List<DatasetField> schema = List.of(datasetColumn("id", DataType.LONG, true));
        Map<String, Object> flat = new HashMap<>();
        flat.put(SourceStatisticsSerializer.STATS_ROW_COUNT, 10L);

        Map<StoragePath, SourceMetadata> allMetadata = new HashMap<>();
        allMetadata.put(path, new SimpleSourceMetadata(schema, "csv", path.toString(), null, null, flat, null));
        Map<StoragePath, Map<String, DataType>> perFileTypes = Map.of(path, Map.of("id", DataType.LONG));

        Map<String, Object> once = ExternalSourceResolver.aggregateFileStatistics(
            listingOf(path),
            allMetadata,
            perFileTypes,
            Map.of("id", DataType.LONG),
            Map.of(),
            false,
            false
        );
        Map<String, Object> twice = ExternalSourceResolver.aggregateFileStatistics(
            listingOf(path, path),
            allMetadata,
            perFileTypes,
            Map.of("id", DataType.LONG),
            Map.of(),
            false,
            false
        );

        assertEquals(10L, ((Number) once.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue());
        assertEquals(
            "a path listed twice is scanned twice, so it must fold twice",
            20L,
            ((Number) twice.get(SourceStatisticsSerializer.STATS_ROW_COUNT)).longValue()
        );
    }

    /**
     * A listing over {@code paths} in order, duplicates included. Only the positional accessors matter here: the
     * aggregate folds by listing POSITION, which is what makes a repeated path count twice, as the scan does.
     */
    private static FileList listingOf(StoragePath... paths) {
        return new FileList() {
            @Override
            public int fileCount() {
                return paths.length;
            }

            @Override
            public StoragePath path(int i) {
                return paths[i];
            }

            @Override
            public long size(int i) {
                return 0;
            }

            @Override
            public long lastModifiedMillis(int i) {
                return 0;
            }

            @Override
            public String originalPattern() {
                return "test-listing";
            }

            @Override
            public PartitionMetadata partitionMetadata() {
                return null;
            }

            @Override
            public boolean isResolved() {
                return true;
            }

            @Override
            public boolean isEmpty() {
                return paths.length == 0;
            }

            @Override
            public long estimatedBytes() {
                return 0;
            }
        };
    }

    // ===== Cache key isolation for dataset queries (_datasource sub-map) =====

    /**
     * Dataset queries store credentials in a {@code _datasource} sub-map rather than at the top level.
     * The cache key builders ({@link ListingCacheKey#build}, {@link SchemaCacheKey#build}, etc.) now walk
     * the sub-map themselves so a call site that forgets to flatten via
     * {@link ExternalSourceResolver#storageConfig} still produces the correct key.
     * {@code storageConfig} is called at every resolver call site regardless (belt-and-suspenders).
     * <p>
     * The tests below verify:
     * <ol>
     *   <li>Raw config with a {@code _datasource} sub-map already produces distinct keys (builder
     *       walks the sub-map directly).</li>
     *   <li>Pre-flattened config (via {@code storageConfig}) also produces distinct keys — same result,
     *       confirming both paths are consistent.</li>
     * </ol>
     * The resolver-level test ({@link #testDatasetAggregateKeyIsolatedByEndpointInDatasource}) pins the
     * end-to-end contract through {@link ExternalSourceResolver#datasetAggregateKey}.
     */
    /**
     * A listing is isolated by credential, and the value that isolates it comes from the provider rather than from
     * this key reading the config. Both halves are asserted, because the second is the behavioural change: a key
     * that scans a config for credential names is guessing which names those are, and the list it guessed with
     * carried {@code access_key} but not {@code session_token}.
     */
    public void testListingCacheKeyDifferentiatesByTheCredentialIdentityTheProviderReports() {
        Map<String, Object> dsA = new HashMap<>(Map.of("access_key", "key-a", "endpoint", "http://s3.example.com"));
        Map<String, Object> dsB = new HashMap<>(Map.of("access_key", "key-b", "endpoint", "http://s3.example.com"));
        Map<String, Object> configA = new HashMap<>(Map.of(ExternalSourceResolver.DATASOURCE_CONFIG_KEY, dsA));
        Map<String, Object> configB = new HashMap<>(Map.of(ExternalSourceResolver.DATASOURCE_CONFIG_KEY, dsB));

        String secretsA = Configured.secretIdentityOf(ExternalSourceResolver.storageConfig(configA), Set.of("access_key"));
        String secretsB = Configured.secretIdentityOf(ExternalSourceResolver.storageConfig(configB), Set.of("access_key"));
        assertNotEquals("two credentials must not derive one secret identity", secretsA, secretsB);
        assertNotEquals(
            "distinct credential identities must address distinct listings",
            ListingCacheKey.build("s3", "bucket", "prefix/", "", secretsA, configA, ""),
            ListingCacheKey.build("s3", "bucket", "prefix/", "", secretsB, configB, "")
        );

        assertEquals(
            "this key must not derive a credential identity from the config itself: only the provider knows which "
                + "of its fields are secret, and a list written here omitted session_token, role_arn and auth",
            ListingCacheKey.build("s3", "bucket", "prefix/", "", "", configA, ""),
            ListingCacheKey.build("s3", "bucket", "prefix/", "", "", configB, "")
        );
    }

    public void testListingCacheKeyDifferentiatesByDatasetEndpoint() {
        Map<String, Object> dsA = new HashMap<>(Map.of("endpoint", "http://endpoint-a.example.com", "region", "us-east-1"));
        Map<String, Object> dsB = new HashMap<>(Map.of("endpoint", "http://endpoint-b.example.com", "region", "us-east-1"));
        Map<String, Object> configA = new HashMap<>(Map.of(ExternalSourceResolver.DATASOURCE_CONFIG_KEY, dsA));
        Map<String, Object> configB = new HashMap<>(Map.of(ExternalSourceResolver.DATASOURCE_CONFIG_KEY, dsB));

        // Two things separate these listings now, and neither is this key reading the config for an endpoint.
        // The provider reports what identifies the store it lists, and the definition version covers every stored
        // setting including the endpoint — so they stay separated even when the provider reports nothing.
        ListingCacheKey byProvider = ListingCacheKey.build(
            "s3",
            "bucket",
            "prefix/",
            Configured.identityOf(Map.of("endpoint", "http://endpoint-a.example.com"), Set.of("endpoint")),
            "",
            configA,
            ""
        );
        ListingCacheKey byOtherProvider = ListingCacheKey.build(
            "s3",
            "bucket",
            "prefix/",
            Configured.identityOf(Map.of("endpoint", "http://endpoint-b.example.com"), Set.of("endpoint")),
            "",
            configB,
            ""
        );
        assertNotEquals("distinct storage identities must address distinct listings", byProvider, byOtherProvider);

        Map<String, Object> versionedA = new HashMap<>(configA);
        versionedA.put(DefinitionVersion.CONFIG_KEY, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        Map<String, Object> versionedB = new HashMap<>(configB);
        versionedB.put(DefinitionVersion.CONFIG_KEY, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
        assertNotEquals(
            "two definitions differing in their endpoint must address distinct listings even with no provider report",
            ListingCacheKey.build("s3", "bucket", "prefix/", "", "", versionedA, ""),
            ListingCacheKey.build("s3", "bucket", "prefix/", "", "", versionedB, "")
        );
    }

    public void testSchemaCacheKeyDifferentiatesByDatasetEndpoint() {
        Map<String, Object> dsA = new HashMap<>(Map.of("endpoint", "http://endpoint-a.example.com"));
        Map<String, Object> dsB = new HashMap<>(Map.of("endpoint", "http://endpoint-b.example.com"));
        Map<String, Object> configA = new HashMap<>(Map.of(ExternalSourceResolver.DATASOURCE_CONFIG_KEY, dsA));
        Map<String, Object> configB = new HashMap<>(Map.of(ExternalSourceResolver.DATASOURCE_CONFIG_KEY, dsB));
        long mtime = 1000L;

        // The endpoint reaches this key by two routes, and neither is the key reading the config for it: the
        // provider reports what identifies the object, and the definition version covers every stored setting.
        String identityA = Configured.identityOf(Map.of("endpoint", "http://endpoint-a.example.com"), Set.of("endpoint"));
        String identityB = Configured.identityOf(Map.of("endpoint", "http://endpoint-b.example.com"), Set.of("endpoint"));
        assertNotEquals("two endpoints must not report one identity", identityA, identityB);
        assertNotEquals(
            "distinct storage identities must address distinct schema entries",
            SchemaCacheKey.build("s3://bucket/file.csv", mtime, TestDatasetIdentities.identity("csv", identityA, configA), false),
            SchemaCacheKey.build("s3://bucket/file.csv", mtime, TestDatasetIdentities.identity("csv", identityB, configB), false)
        );

        Map<String, Object> versionedA = new HashMap<>(configA);
        versionedA.put(DefinitionVersion.CONFIG_KEY, "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
        Map<String, Object> versionedB = new HashMap<>(configB);
        versionedB.put(DefinitionVersion.CONFIG_KEY, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
        assertNotEquals(
            "two definitions differing in their endpoint must separate even with no provider report",
            SchemaCacheKey.build("s3://bucket/file.csv", mtime, TestDatasetIdentities.identity("csv", "", versionedA), false),
            SchemaCacheKey.build("s3://bucket/file.csv", mtime, TestDatasetIdentities.identity("csv", "", versionedB), false)
        );
    }

    /**
     * Credentials now separate schema addresses, reversing what this case previously asserted - that the schema
     * cache is shared across users. Driven through {@code Configured.secretIdentityOf}, which is how the digest is
     * actually derived, rather than by handing a raw config to the key, which reads nothing from it but the
     * definition version and would make the assertion unfalsifiable.
     * <p>
     * It asserts on the FLATTENED config, because {@code secretIdentityOf} tests top-level keys: credentials still
     * nested under {@code _datasource} yield an empty digest, which the second half pins so that the distinction
     * is recorded rather than discovered again. The resolver passes {@code storageConfig(config)} at every mint
     * site, and the digest itself reaches the key from the provider's own {@code Configured}, so production is on
     * the flattened side of this.
     */
    public void testSchemaCacheKeySeparatesDatasetCredentials() {
        Map<String, Object> dsA = new HashMap<>(Map.of("access_key", "key-a", "endpoint", "http://s3.example.com"));
        Map<String, Object> dsB = new HashMap<>(Map.of("access_key", "key-b", "endpoint", "http://s3.example.com"));
        Map<String, Object> configA = new HashMap<>(Map.of(ExternalSourceResolver.DATASOURCE_CONFIG_KEY, dsA));
        Map<String, Object> configB = new HashMap<>(Map.of(ExternalSourceResolver.DATASOURCE_CONFIG_KEY, dsB));
        long mtime = 1000L;
        Set<String> secrets = Set.of("access_key");
        String path = "s3://bucket/file.csv";

        Map<String, Object> flatA = ExternalSourceResolver.storageConfig(configA);
        Map<String, Object> flatB = ExternalSourceResolver.storageConfig(configB);
        String digestA = Configured.secretIdentityOf(flatA, secrets);
        String digestB = Configured.secretIdentityOf(flatB, secrets);
        assertNotEquals("two access keys must digest differently, or the rest proves nothing", digestA, digestB);
        assertNotEquals(
            "schema keys differing only in their credentials must not share an address",
            SchemaCacheKey.build(path, mtime, TestDatasetIdentities.identity("csv", "", digestA, flatA), false),
            SchemaCacheKey.build(path, mtime, TestDatasetIdentities.identity("csv", "", digestB, flatB), false)
        );
        // The same credential VALUE arriving in a different config object must still share one address. Built
        // from an independent map rather than reusing flatA: comparing one expression with itself would only
        // restate that DatasetIdentity.of is deterministic, which DatasetIdentityTests already pins, and would
        // survive a digest that keyed on anything about the map other than its contents.
        Map<String, Object> dsAagain = new HashMap<>(Map.of("endpoint", "http://s3.example.com", "access_key", "key-a"));
        Map<String, Object> flatAagain = ExternalSourceResolver.storageConfig(
            new HashMap<>(Map.of(ExternalSourceResolver.DATASOURCE_CONFIG_KEY, dsAagain))
        );
        assertNotSame("a genuinely separate config object", flatA, flatAagain);
        assertEquals(
            "the same credential value must still share one address, whatever map it arrived in",
            SchemaCacheKey.build(path, mtime, TestDatasetIdentities.identity("csv", "", digestA, flatA), false),
            SchemaCacheKey.build(
                path,
                mtime,
                TestDatasetIdentities.identity("csv", "", Configured.secretIdentityOf(flatAagain, secrets), flatAagain),
                false
            )
        );

        assertEquals(
            "a credential still nested under _datasource digests to nothing, because secretIdentityOf tests "
                + "top-level keys; the resolver flattens before it mints, so production does not rely on this",
            "",
            Configured.secretIdentityOf(configA, secrets)
        );
    }

    public void testFileMetadataCacheKeyDifferentiatesByStorageIdentity() {
        // The endpoint reaches this key one way, and it is not the key reading the config for it: the provider
        // reports what identifies the objects it reads, and an endpoint is one of the settings it names.
        FileMetadataCacheKey rawA = new FileMetadataCacheKey(
            "s3://bucket/file.csv",
            Configured.identityOf(Map.of("endpoint", "http://endpoint-a.example.com"), Set.of("endpoint"))
        );
        FileMetadataCacheKey rawB = new FileMetadataCacheKey(
            "s3://bucket/file.csv",
            Configured.identityOf(Map.of("endpoint", "http://endpoint-b.example.com"), Set.of("endpoint"))
        );
        assertNotEquals("distinct storage identities must address distinct file-metadata entries", rawA, rawB);
    }

    /**
     * Pins the end-to-end resolver path: {@link ExternalSourceResolver#datasetAggregateKey} must produce
     * different {@link SchemaCacheKey}s for dataset configs that differ only in {@code _datasource.endpoint},
     * without pre-flattening via {@code storageConfig}. If the {@code storageConfig(config)} call inside
     * {@code datasetAggregateKey} is removed, this test catches the regression.
     */
    public void testDatasetAggregateKeyIsolatedByEndpointInDatasource() {
        ExternalSourceResolver resolver = datasetGateResolver(null);
        // datasetAggregateKey requires at least 2 files (the dataset-level aggregate is only meaningful
        // for multi-file datasets; single-file listings return null to fall back to per-file caching).
        FileList listing = GlobExpander.fileListOf(
            List.of(entry("s3://bucket/data/a.ndjson", 100), entry("s3://bucket/data/b.ndjson", 200)),
            "s3://bucket/data/*.ndjson"
        );
        Map<String, Object> dsA = new HashMap<>(Map.of("endpoint", "http://endpoint-a.example.com"));
        Map<String, Object> dsB = new HashMap<>(Map.of("endpoint", "http://endpoint-b.example.com"));
        Map<String, Object> configA = new HashMap<>(Map.of(ExternalSourceResolver.DATASOURCE_CONFIG_KEY, dsA));
        Map<String, Object> configB = new HashMap<>(Map.of(ExternalSourceResolver.DATASOURCE_CONFIG_KEY, dsB));

        // The resolver folds the provider's report into the aggregate key, so give the two resolves the identities
        // two providers over different endpoints would report.
        DatasetAggregateKey keyA = resolver.datasetAggregateKey(
            listing,
            Configured.identityOf(Map.of("endpoint", "http://endpoint-a.example.com"), Set.of("endpoint")),
            "",
            configA
        );
        DatasetAggregateKey keyB = resolver.datasetAggregateKey(
            listing,
            Configured.identityOf(Map.of("endpoint", "http://endpoint-b.example.com"), Set.of("endpoint")),
            "",
            configB
        );
        assertNotNull("ndjson listing must qualify for a dataset aggregate key", keyA);
        assertNotNull("ndjson listing must qualify for a dataset aggregate key", keyB);
        assertNotEquals("datasetAggregateKey must produce different keys for different _datasource.endpoint values", keyA, keyB);
    }

    /**
     * When a warmer resolver sets {@link ExternalSourceResolver#leaderFailureAsCancellation(boolean)} to
     * {@code true}, a non-cancellation listing failure on the warmer translates to {@link TaskCancelledException}
     * so a waiting query resolver transparently retries as leader and succeeds.
     */
    public void testLeaderFailureAsCancellationRetriesWaitingResolve() throws Exception {
        String glob = "s3://bucket/data/*/*.csv";
        String f1 = "s3://bucket/data/d1/a.csv";
        String f2 = "s3://bucket/data/d2/b.csv";
        Map<String, List<DatasetField>> schemas = Map.of(
            f1,
            List.of(datasetColumn("a", DataType.LONG, true)),
            f2,
            List.of(datasetColumn("a", DataType.LONG, true))
        );
        CountDownLatch leaderInFlight = new CountDownLatch(1);
        CountDownLatch releaseLeader = new CountDownLatch(1);
        AtomicInteger listObjectsCalls = new AtomicInteger();
        StubStorageProvider provider = new StubStorageProvider(
            Map.of("s3://bucket/data/d1", List.of(entry(f1, 10)), "s3://bucket/data/d2", List.of(entry(f2, 10))),
            schemas
        ) {
            @Override
            public boolean listsInKeyOrder() {
                return true;
            }

            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) {
                return new StorageChildren(
                    List.of(),
                    List.of(StoragePath.of("s3://bucket/data/d1"), StoragePath.of("s3://bucket/data/d2"))
                );
            }

            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
                if (listObjectsCalls.getAndIncrement() == 0) {
                    leaderInFlight.countDown();
                    try {
                        if (releaseLeader.await(10, TimeUnit.SECONDS) == false) {
                            throw new AssertionError("timed out waiting for releaseLeader");
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new RuntimeException("interrupted", e);
                    }
                    throw ExceptionsHelper.convertToRuntime(new IOException("transient store failure"));
                }
                return super.listObjects(prefix, recursive);
            }
        };
        DataSourceModule module = csvDataSourceModule(
            provider,
            csvStatsStubReader(schemas, new AtomicInteger()),
            new NoopCircuitBreaker("test"),
            false
        );
        Settings cacheSettings = Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "30s")
            .build();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheSettings)) {
            ExternalSourceResolver warmer = new ExternalSourceResolver(executor, module, Settings.EMPTY, cacheService);
            warmer.leaderFailureAsCancellation(true);
            ExternalSourceResolver query = new ExternalSourceResolver(
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                module,
                Settings.EMPTY,
                cacheService
            );

            ExternalSourceSpec spec = new ExternalSourceSpec(glob, Map.of("format", "csv"));
            PlainActionFuture<ExternalSourceResolution> warmerFuture = new PlainActionFuture<>();
            PlainActionFuture<ExternalSourceResolution> queryFuture = new PlainActionFuture<>();

            warmer.resolve(List.of(spec), null, null, null, null, null, false, warmerFuture);
            assertTrue("warmer did not enter listing", leaderInFlight.await(10, TimeUnit.SECONDS));

            query.resolve(List.of(spec), null, null, null, null, null, false, queryFuture);
            assertFalse("query should wait on warmer listing flight", queryFuture.isDone());

            releaseLeader.countDown();

            ExecutionException warmerErr = expectThrows(ExecutionException.class, warmerFuture::get);
            assertNotNull(ExceptionsHelper.unwrap(warmerErr, TaskCancelledException.class));

            ExternalSourceResolution resolution = queryFuture.get(10, TimeUnit.SECONDS);
            assertEquals(2, soleResolvedSource(resolution, glob).fileList().fileCount());
            assertEquals(3, listObjectsCalls.get());
        } finally {
            terminate(executor);
        }
    }

    public void testStrictDeclaredNonePartitionSchemaDiscoverySkipsListingAndReads() throws Exception {
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        config.put("format", "parquet");
        config.put(PartitionConfig.CONFIG_PARTITIONING_DETECTION, "none");
        DatasetMapping mapping = new DatasetMapping(
            new DatasetMapping.Mappings(
                DatasetMapping.Dynamic.FALSE,
                Map.of("id", new DatasetFieldMapping("integer", null), "name", new DatasetFieldMapping("keyword", null))
            )
        );
        List<StorageEntry> listing = List.of(entry("s3://bucket/data/a.parquet", 100), entry("s3://bucket/data/b.parquet", 200));
        Map<String, List<DatasetField>> schemas = Map.of(
            "s3://bucket/data/a.parquet",
            List.of(attr("id", DataType.INTEGER), attr("name", DataType.KEYWORD))
        );
        AtomicInteger metadataReads = new AtomicInteger();
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            CountingStorageProvider provider = new CountingStorageProvider(Map.of(PREFIX, listing), schemas);
            ExternalSourceResolver resolver = buildStatsResolver(
                provider,
                new ThreeFileStats(schemas, Map.of()),
                metadataReads,
                cacheService
            );
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(GLOB), Map.of(GLOB, config), null, Map.of(GLOB, mapping), Set.of(), Set.of(GLOB), future);
            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(future.actionGet(), GLOB);
            assertEquals("zero listings for strict declared schema with no partitions", 0, provider.listCallCount.get());
            assertEquals("zero footer reads for strict declared schema discovery", 0, metadataReads.get());
            assertEquals(FileList.EMPTY, resolved.fileList());
            assertEquals(
                "stats must be marked partial when listing is skipped",
                Boolean.TRUE,
                resolved.metadata().sourceMetadata().get(SourceStatisticsSerializer.STATS_PARTIAL)
            );
            assertEquals(Set.of("id", "name"), fieldNamesOf(resolved.metadata()));
        }
    }

    public void testStrictDeclaredTypedTemplateStillLists() throws Exception {
        String glob = "s3://bucket/data/*/*/*.parquet";
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        config.put("format", "parquet");
        config.put(PartitionConfig.CONFIG_PARTITIONING_DETECTION, "template");
        config.put(PartitionConfig.CONFIG_PARTITIONING_PATH, "{year}/{month}");
        config.put(PartitionConfig.CONFIG_PARTITION_TYPES, "year:integer,month:keyword");
        DatasetMapping mapping = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.FALSE, Map.of("id", new DatasetFieldMapping("integer", null)))
        );
        List<StorageEntry> listing = List.of(entry("s3://bucket/data/2025/01/a.parquet", 100));
        Map<String, List<DatasetField>> schemas = Map.of("s3://bucket/data/2025/01/a.parquet", List.of(attr("id", DataType.INTEGER)));
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            CountingStorageProvider provider = new CountingStorageProvider(Map.of(PREFIX, listing), schemas);
            ExternalSourceResolver resolver = buildStatsResolver(provider, new ThreeFileStats(schemas, Map.of()), null, cacheService);
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(glob), Map.of(glob, config), null, Map.of(glob, mapping), Set.of(), Set.of(glob), future);
            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(future.actionGet(), glob);
            assertTrue("typed template must still list to verify partition layout", provider.listCallCount.get() > 0);
            assertEquals(Set.of("id", "year", "month"), fieldNamesOf(resolved.metadata()));
        }
    }

    public void testStrictDeclaredNonePartitionFormatConflictStillFails() throws Exception {
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        config.put("format", "parquet");
        config.put(PartitionConfig.CONFIG_PARTITIONING_DETECTION, "none");
        DatasetMapping mapping = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.FALSE, Map.of("id", new DatasetFieldMapping("integer", null)))
        );
        for (String resource : List.of(
            "s3://bucket/data/*.csv",
            "s3://bucket/data/a.csv,s3://bucket/data/b.parquet",
            "s3://bucket/data/*.{csv,tsv}"
        )) {
            try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
                CountingStorageProvider provider = new CountingStorageProvider(Map.of(), Map.of());
                StubFormatReaderWithStats formatReader = new StubFormatReaderWithStats(Map.of(), Map.of(), null);
                ExternalSourceResolver resolver = buildResolver(
                    provider,
                    Set.of(FormatSpec.of("parquet", ".parquet"), FormatSpec.of("csv", ".csv"), FormatSpec.of("tsv", ".tsv")),
                    Map.of(
                        "parquet",
                        (s, bf) -> formatReader,
                        "csv",
                        (s, bf) -> new CsvFormatReader(bf, "csv", List.of(".csv")),
                        "tsv",
                        (s, bf) -> new CsvFormatReader(bf, "tsv", List.of(".tsv"))
                    ),
                    cacheService,
                    Settings.EMPTY
                );
                PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
                resolvePaths(
                    resolver,
                    List.of(resource),
                    Map.of(resource, config),
                    null,
                    Map.of(resource, mapping),
                    Set.of(),
                    Set.of(resource),
                    future
                );
                IllegalArgumentException ex = assertThrows(
                    "expected format conflict for " + resource,
                    IllegalArgumentException.class,
                    future::actionGet
                );
                assertEquals("format conflict must still reject without listing for " + resource, 0, provider.listCallCount.get());
                assertTrue("expected format conflict message, got: " + ex.getMessage(), ex.getMessage().contains("csv"));
            }
        }
    }

    public void testStrictDeclaredNonePartitionMixedBraceAlternationFallsBackToListing() throws Exception {
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        config.put("format", "parquet");
        config.put(PartitionConfig.CONFIG_PARTITIONING_DETECTION, "none");
        DatasetMapping mapping = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.FALSE, Map.of("id", new DatasetFieldMapping("integer", null)))
        );
        List<StorageEntry> parquetOnly = List.of(entry("s3://bucket/data/a.parquet", 100));
        for (String resource : List.of("s3://bucket/data/*.{parquet,csv}", "s3://bucket/data/*.{csv,parquet}")) {
            try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
                CountingStorageProvider provider = new CountingStorageProvider(Map.of("s3://bucket/data/", parquetOnly), Map.of());
                StubFormatReaderWithStats formatReader = new StubFormatReaderWithStats(Map.of(), Map.of(), null);
                ExternalSourceResolver resolver = buildResolver(
                    provider,
                    Set.of(FormatSpec.of("parquet", ".parquet"), FormatSpec.of("csv", ".csv")),
                    Map.of("parquet", (s, bf) -> formatReader, "csv", (s, bf) -> new CsvFormatReader(bf, "csv", List.of(".csv"))),
                    cacheService,
                    Settings.EMPTY
                );
                PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
                resolvePaths(
                    resolver,
                    List.of(resource),
                    Map.of(resource, config),
                    null,
                    Map.of(resource, mapping),
                    Set.of(),
                    Set.of(resource),
                    future
                );
                ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(future.actionGet(), resource);
                assertTrue("mixed wildcard alternation must fall back to listing for " + resource, provider.listCallCount.get() > 0);
                assertEquals(Set.of("id"), fieldNamesOf(resolved.metadata()));
            }
        }
    }

    public void testStrictDeclaredNonePartitionOversizedCartesianBraceDeclinesZeroListing() {
        FormatReaderRegistry registry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        registry.registerLazy("parquet", (s, bf) -> new StubFormatReader(Map.of()), Settings.EMPTY, blockFactory);
        registry.registerExtension(".parquet", "parquet");
        assertFalse(
            "oversized Cartesian brace expansion must decline zero-listing without exhausting heap",
            FormatNameResolver.rejectConflictingResourceFormats(
                "s3://bucket/data/*{1..1024}{1..1024}{1..1024}.parquet",
                "parquet",
                registry
            )
        );
    }

    public void testStrictDeclaredNonePartitionUnexpandedBraceFallsBackToListing() throws Exception {
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        config.put("format", "parquet");
        config.put(PartitionConfig.CONFIG_PARTITIONING_DETECTION, "none");
        DatasetMapping mapping = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.FALSE, Map.of("id", new DatasetFieldMapping("integer", null)))
        );
        for (String resource : List.of("s3://bucket/data/{a{b,c},d}.parquet", "s3://bucket/data/{a{b,c},d}/*.parquet")) {
            try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
                CountingStorageProvider provider = new CountingStorageProvider(Map.of(), Map.of());
                ExternalSourceResolver resolver = buildStatsResolver(provider, new ThreeFileStats(Map.of(), Map.of()), null, cacheService);
                PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
                resolvePaths(
                    resolver,
                    List.of(resource),
                    Map.of(resource, config),
                    null,
                    Map.of(resource, mapping),
                    Set.of(),
                    Set.of(resource),
                    future
                );
                // Unexpanded nested brace (filename or directory) declines zero-listing and hits GlobMatcher.
                IllegalArgumentException ex = assertThrows(
                    "expected nested brace rejection for " + resource,
                    IllegalArgumentException.class,
                    future::actionGet
                );
                assertTrue(
                    "expected nested brace rejection for " + resource + ", got: " + ex.getMessage(),
                    ex.getMessage().contains("nested brace")
                );
            }
        }
        // HTTP(S) paths strip query strings/fragments in StoragePath.of, so nested directory braces decline
        // zero-listing while normal query-string URLs remain valid.
        FormatReaderRegistry registry = new FormatReaderRegistry(new DecompressionCodecRegistry());
        registry.registerLazy("parquet", (s, bf) -> new StubFormatReader(Map.of()), Settings.EMPTY, blockFactory);
        registry.registerExtension(".parquet", "parquet");
        assertFalse(
            "https nested directory brace must decline zero-listing",
            FormatNameResolver.rejectConflictingResourceFormats(
                "https://example.com/data/{a{b,c},d}/*.parquet?token=1",
                "parquet",
                registry
            )
        );
        assertTrue(
            "https URL with query string must remain statically valid",
            FormatNameResolver.rejectConflictingResourceFormats("https://example.com/data/a.parquet?token=1&sig=abc", "parquet", registry)
        );
    }

    public void testStrictDeclaredNonePartitionEmitsUnusablePartitionSpecNotice() throws Exception {
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        config.put("format", "parquet");
        config.put(PartitionConfig.CONFIG_PARTITIONING_DETECTION, "none");
        config.put(PartitionSpec.CONFIG_PARTITION_SPEC, "not-a-valid-spec");
        DatasetMapping mapping = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.FALSE, Map.of("id", new DatasetFieldMapping("integer", null)))
        );
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            CountingStorageProvider provider = new CountingStorageProvider(Map.of(), Map.of());
            ExternalSourceResolver resolver = buildStatsResolver(provider, new ThreeFileStats(Map.of(), Map.of()), null, cacheService);
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(GLOB), Map.of(GLOB, config), null, Map.of(GLOB, mapping), Set.of(), Set.of(GLOB), future);
            ExternalSourceResolution resolution = future.actionGet();
            assertEquals(0, provider.listCallCount.get());
            assertTrue(
                "expected partition_spec notice, got: " + resolution.warnings(),
                resolution.warnings().stream().anyMatch(w -> w.contains(PartitionSpec.CONFIG_PARTITION_SPEC))
            );
        }
    }

    public void testStrictDeclaredNonePartitionWidthLimitStillFails() throws Exception {
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        config.put("format", "parquet");
        config.put(PartitionConfig.CONFIG_PARTITIONING_DETECTION, "none");
        config.put("schema_max_fields", 1);
        DatasetMapping mapping = new DatasetMapping(
            new DatasetMapping.Mappings(
                DatasetMapping.Dynamic.FALSE,
                Map.of("a", new DatasetFieldMapping("integer", null), "b", new DatasetFieldMapping("integer", null))
            )
        );
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            CountingStorageProvider provider = new CountingStorageProvider(Map.of(), Map.of());
            ExternalSourceResolver resolver = buildStatsResolver(provider, new ThreeFileStats(Map.of(), Map.of()), null, cacheService);
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(GLOB), Map.of(GLOB, config), null, Map.of(GLOB, mapping), Set.of(), Set.of(GLOB), future);
            assertThrows(Exception.class, future::actionGet);
            assertEquals(0, provider.listCallCount.get());
        }
    }

    public void testNonStrictDeclaredNonePartitionSchemaDiscoveryStillLists() throws Exception {
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        config.put("format", "parquet");
        config.put(PartitionConfig.CONFIG_PARTITIONING_DETECTION, "none");
        DatasetMapping mapping = new DatasetMapping(
            new DatasetMapping.Mappings(DatasetMapping.Dynamic.TRUE, Map.of("id", new DatasetFieldMapping("integer", null)))
        );
        List<StorageEntry> listing = List.of(entry("s3://bucket/data/a.parquet", 100));
        Map<String, List<DatasetField>> schemas = Map.of(
            "s3://bucket/data/a.parquet",
            List.of(attr("id", DataType.INTEGER), attr("extra", DataType.KEYWORD))
        );
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            CountingStorageProvider provider = new CountingStorageProvider(Map.of(PREFIX, listing), schemas);
            ExternalSourceResolver resolver = buildStatsResolver(provider, new ThreeFileStats(schemas, Map.of()), null, cacheService);
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(GLOB), Map.of(GLOB, config), null, Map.of(GLOB, mapping), Set.of(), Set.of(GLOB), future);
            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(future.actionGet(), GLOB);
            assertTrue("non-strict mapping must still list to infer undeclared columns", provider.listCallCount.get() > 0);
            assertEquals(Set.of("id", "extra"), fieldNamesOf(resolved.metadata()));
        }
    }

    public void testInferredFfwNonePartitionSchemaDiscoveryListsSingleFile() throws Exception {
        List<StorageEntry> listing = new ArrayList<>();
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        for (int i = 0; i < 20; i++) {
            String path = String.format(Locale.ROOT, "s3://bucket/data/part-%06d.parquet", i);
            listing.add(entry(path, 100));
            schemas.put(path, List.of(attr("x", DataType.INTEGER)));
        }
        Map<String, Object> config = new HashMap<>(configFor(FormatReader.SchemaResolution.FIRST_FILE_WINS));
        config.put(PartitionConfig.CONFIG_PARTITIONING_DETECTION, "none");
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheEnabledSettings())) {
            CountingStorageProvider provider = new CountingStorageProvider(Map.of(PREFIX, listing), schemas);
            ExternalSourceResolver resolver = buildStatsResolver(provider, new ThreeFileStats(schemas, Map.of()), null, cacheService);
            PlainActionFuture<ExternalSourceResolution> future = new PlainActionFuture<>();
            resolvePaths(resolver, List.of(GLOB), Map.of(GLOB, config), null, null, Set.of(), Set.of(GLOB), future);
            ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(future.actionGet(), GLOB);
            assertEquals("inferred FFW with partition_detection: none bounds to 1 file", 1, resolved.fileList().fileCount());
            assertTrue(resolved.fileList().isTruncated());
        }
    }

    private static Set<String> fieldNamesOf(ExternalSourceMetadata metadata) {
        Set<String> names = new HashSet<>();
        for (DatasetField field : metadata.schema()) {
            names.add(field.name());
        }
        return names;
    }

    public void testBoundedForegroundRowsQueryAgainstOversizedCachedUnboundedListingRespectsCap() throws Exception {
        String csvGlob = "s3://bounded-cap/*.csv";
        List<StorageEntry> entries = new ArrayList<>(12);
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        for (int i = 0; i < 12; i++) {
            String path = String.format(Locale.ROOT, "s3://bounded-cap/f%02d.csv", i);
            entries.add(entry(path, 16));
            schemas.put(path, List.of(datasetColumn("id", DataType.LONG, true)));
        }
        CountingStorageProvider provider = new CountingStorageProvider(Map.of("s3://bounded-cap/", entries), schemas);
        DataSourceModule module = csvDataSourceModule(
            provider,
            csvStatsStubReader(schemas, new AtomicInteger()),
            new NoopCircuitBreaker("test"),
            false
        );
        Settings cacheSettings = Settings.builder()
            .put("esql.external.cache.size", "10mb")
            .put("esql.external.cache.enabled", true)
            .put("esql.external.cache.listing.ttl", "5m")
            .build();
        AtomicInteger maxDiscoveredFiles = new AtomicInteger(100);
        try (ExternalSourceCacheService cacheService = new ExternalSourceCacheService(cacheSettings)) {
            ExternalSourceResolver unboundedResolver = new ExternalSourceResolver(
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                module,
                Settings.EMPTY,
                cacheService,
                null,
                1,
                null,
                maxDiscoveredFiles::get,
                null,
                null,
                null
            );
            ExternalSourceSpec spec = new ExternalSourceSpec(
                csvGlob,
                Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 3)
            );
            PlainActionFuture<ExternalSourceResolution> warmFut = new PlainActionFuture<>();
            // EAGER_STATS with externalPagedReducers=false populates the 12-file UNBOUNDED cache entry.
            unboundedResolver.resolve(List.of(spec), null, null, Set.of(spec), Set.of(), null, false, warmFut);
            assertEquals(12, soleResolvedSource(warmFut.actionGet(), csvGlob).fileList().fileCount());
            int listsAfterWarm = provider.listCallCount.get();

            // Lower max_discovered_files to 5 (< 12 cached entries, >= sample_size 3) with warming disabled.
            // A bounded foreground rows query (demand.requiresStats == false) must not serve the wider
            // cached unbounded entry; it runs one bounded LIST, stops at 3 files, and succeeds.
            maxDiscoveredFiles.set(5);
            PlainActionFuture<ExternalSourceResolution> boundedFut = new PlainActionFuture<>();
            unboundedResolver.resolve(List.of(spec), null, null, Set.of(), Set.of(), null, false, boundedFut);
            ExternalSourceResolution.ResolvedSource bounded = soleResolvedSource(boundedFut.actionGet(), csvGlob);
            assertEquals(3, bounded.fileList().fileCount());
            assertTrue(bounded.fileList().isTruncated());
            assertEquals(listsAfterWarm + 1, provider.listCallCount.get());
        }
    }

    /**
     * End-to-end bounded producer-to-consumer proof across {@link ExternalSourceResolver},
     * {@link ExternalSourceResolution.ResolvedSource}, {@link ExternalRelation},
     * {@link ExternalSourceExec}, {@link SplitDiscoveryPhase}, and {@link FileSplitProvider} with the
     * canonical unbounded alias kept absent throughout both phases.
     */
    public void testBoundedResolvedListingProvenanceReachesSplitDiscoveryWithAliasAbsent() throws Exception {
        String csvGlob = "s3://whole-hop/*.csv";
        List<StorageEntry> entries = new ArrayList<>(3);
        Map<String, List<DatasetField>> schemas = new HashMap<>();
        for (int i = 0; i < 3; i++) {
            String path = String.format(Locale.ROOT, "s3://whole-hop/f%02d.csv", i);
            entries.add(entry(path, 16));
            schemas.put(path, List.of(datasetColumn("id", DataType.LONG, true)));
        }
        Map<String, Object> config = Map.of("format", "csv", "schema_resolution", "first_file_wins", "partition_sample_size", 10);
        ListingCacheKey canonicalKey = DatasetListingService.listingCacheKey(
            csvGlob,
            StoragePath.of(csvGlob),
            "",
            "",
            null,
            config,
            ListingExtents.UNBOUNDED,
            null
        );
        CountingStorageProvider counting = new CountingStorageProvider(Map.of("s3://whole-hop/", entries), schemas);
        AtomicInteger pageCalls = new AtomicInteger();
        StorageProvider pagedProvider = new StorageProvider() {
            @Override
            public StorageObject newObject(StoragePath path) {
                return counting.newObject(path);
            }

            @Override
            public StorageObject newObject(StoragePath path, long length) {
                return counting.newObject(path, length);
            }

            @Override
            public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
                return counting.newObject(path, length, lastModified);
            }

            @Override
            public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
                return counting.listObjects(prefix, recursive);
            }

            @Override
            public ListingPage listObjectsPage(StoragePath dir, String namePrefix, boolean recursive, @Nullable String token) {
                pageCalls.incrementAndGet();
                return new ListingPage(entries, null);
            }

            @Override
            public StorageChildren listChildren(StoragePath prefix, int limit) {
                return counting.listChildren(prefix, limit);
            }

            @Override
            public boolean exists(StoragePath path) throws IOException {
                return counting.exists(path);
            }

            @Override
            public List<String> supportedSchemes() {
                return counting.supportedSchemes();
            }

            @Override
            public void close() {
                counting.close();
            }
        };
        Settings cacheSettings = cacheEnabledSettings();
        AtomicInteger suppressedPublishes = new AtomicInteger();
        ExecutorService io = Executors.newFixedThreadPool(2);
        try (ExternalSourceCacheService cache = new ExternalSourceCacheService(cacheSettings) {
            @Override
            public void publishListingIfAbsent(ListingCacheKey key, FileList listing, long expectedGeneration) {
                if (canonicalKey.equals(key)) {
                    suppressedPublishes.incrementAndGet();
                    return;
                }
                super.publishListingIfAbsent(key, listing, expectedGeneration);
            }
        }) {
            try {
                long genBefore = cache.captureListingGeneration(canonicalKey);
                DatasetListingService listingService = new DatasetListingService(cacheSettings, cache, () -> 100, null, null, null);
                DataSourcePlugin plugin = new DataSourcePlugin() {
                    @Override
                    public Set<String> supportedSchemes() {
                        return Set.of("s3");
                    }

                    @Override
                    public Set<FormatSpec> formatSpecs() {
                        return Set.of(FormatSpec.of("csv", ".csv"));
                    }

                    @Override
                    public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
                        return Map.of("s3", stubStorageProviderFactory(pagedProvider));
                    }

                    @Override
                    public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
                        FormatReader reader = csvStatsStubReader(schemas, new AtomicInteger());
                        return Map.of("csv", (s, bf) -> reader);
                    }
                };
                BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
                    .breaker(new NoopCircuitBreaker("test"))
                    .build();
                List<DataSourcePlugin> plugins = List.of(plugin);
                DataSourceModule module = new DataSourceModule(
                    plugins,
                    DataSourceCapabilities.build(plugins),
                    cacheSettings,
                    blockFactory,
                    EsExecutors.DIRECT_EXECUTOR_SERVICE,
                    new DataSourceCredentials(ENCRYPTION_SERVICE),
                    () -> false,
                    null,
                    null,
                    null,
                    null,
                    LocalFileAccess.UNRESTRICTED,
                    null,
                    listingService
                );
                ExternalSourceResolver resolver = new ExternalSourceResolver(
                    EsExecutors.DIRECT_EXECUTOR_SERVICE,
                    module,
                    cacheSettings,
                    cache,
                    null,
                    1,
                    null,
                    () -> 100,
                    null,
                    null,
                    null,
                    listingService
                );
                ExternalSourceSpec spec = new ExternalSourceSpec(csvGlob, config);
                PlainActionFuture<ExternalSourceResolution> resolveFut = new PlainActionFuture<>();
                resolver.resolve(List.of(spec), null, null, Set.of(), Set.of(), null, true, resolveFut);
                ExternalSourceResolution.ResolvedSource resolved = soleResolvedSource(resolveFut.actionGet(), csvGlob);

                assertEquals(
                    new FileList.CanonicalListingProvenance(canonicalKey, genBefore),
                    resolved.fileList().canonicalListingProvenance()
                );
                assertEquals(1, suppressedPublishes.get());
                assertNull("canonical alias must remain absent after Phase 1", cache.getListingIfPresent(canonicalKey));
                int listsAfterResolve = counting.listCallCount.get();
                int pagesAfterResolve = pageCalls.get();
                assertTrue("Phase 1 must list at least once", listsAfterResolve + pagesAfterResolve >= 1);

                List<Attribute> attrs = new ArrayList<>();
                for (DatasetField field : resolved.metadata().schema()) {
                    attrs.add(
                        new FieldAttribute(
                            Source.EMPTY,
                            field.name(),
                            new EsField(field.name(), field.dataType(), Map.of(), false, EsField.TimeSeriesFieldType.NONE)
                        )
                    );
                }
                ExternalRelation relation = new ExternalRelation(
                    Source.EMPTY,
                    csvGlob,
                    resolved.metadata(),
                    attrs,
                    resolved.fileList(),
                    resolved.schemaMap(),
                    "whole_hop",
                    List.of(),
                    resolved.declaredReadSpec()
                );
                ExternalSourceExec exec = relation.toPhysicalExec().withPagedListing(true);
                assertEquals(
                    new FileList.CanonicalListingProvenance(canonicalKey, genBefore),
                    exec.fileList().canonicalListingProvenance()
                );

                PlainActionFuture<SplitDiscoveryPhase.Result> discoveryFut = new PlainActionFuture<>();
                SplitDiscoveryPhase.resolveExternalSplitsWithStatsAsync(
                    exec,
                    module.sourceFactories(),
                    SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES,
                    () -> false,
                    List.of(),
                    3,
                    PlanningMemory.NONE,
                    1,
                    TransportVersion.current(),
                    false,
                    true,
                    false,
                    io,
                    discoveryFut
                );
                SplitDiscoveryPhase.Result discovery = discoveryFut.actionGet(10, TimeUnit.SECONDS);
                try {
                    ExternalSourceExec discovered = (ExternalSourceExec) discovery.plan();
                    assertEquals(3, discovered.splits().size());
                    assertEquals("Phase 2 must issue 0 live listObjectsPage calls", pagesAfterResolve, pageCalls.get());
                    assertEquals("Phase 2 must issue 0 live listObjects calls", listsAfterResolve, counting.listCallCount.get());
                    assertNull("handed shortcut must not write canonical alias", cache.getListingIfPresent(canonicalKey));
                    assertNull("handed shortcut must not write prefix entry", cache.getPrefixListingIfPresent(canonicalKey));
                } finally {
                    SplitDiscoveryPhase.closeContinuations(discovery.plan());
                }
            } finally {
                terminate(io);
            }
        }
    }
}
