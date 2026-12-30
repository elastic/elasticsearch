/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.orc;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.Decimal64ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DecimalColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DoubleColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.ListColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.StructColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.TimestampColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.hadoop.hive.ql.io.sarg.PredicateLeaf;
import org.apache.hadoop.hive.ql.io.sarg.SearchArgument;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;
import org.apache.orc.BinaryColumnStatistics;
import org.apache.orc.BooleanColumnStatistics;
import org.apache.orc.ColumnStatistics;
import org.apache.orc.DoubleColumnStatistics;
import org.apache.orc.IntegerColumnStatistics;
import org.apache.orc.OrcFile;
import org.apache.orc.Reader;
import org.apache.orc.RecordReader;
import org.apache.orc.StringColumnStatistics;
import org.apache.orc.StripeInformation;
import org.apache.orc.StripeStatistics;
import org.apache.orc.TypeDescription;
import org.apache.orc.impl.BufferChunk;
import org.apache.orc.impl.OrcTail;
import org.apache.orc.impl.ReaderImpl;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.time.DateFormatter;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.Utf8Sanitizer;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.core.QlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.Check;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.SyntheticColumns;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalByteCache;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.cache.ParsedFooterCache;
import org.elasticsearch.xpack.esql.datasources.spi.AggregatePushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnBlockConversions;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnarRowDropHelper;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThreshold;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThresholdAware;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadCounters;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader.SplitRange;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SharedErrorBudget;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceStatistics;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.DateTimeException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.IntConsumer;

/**
 * {@link RangeAwareFormatReader} implementation for Apache ORC files.
 *
 * <p>Uses ORC's vectorized reader ({@link VectorizedRowBatch}) which maps naturally to
 * ESQL's columnar {@link Block}/{@link Page} model. Each ORC {@link ColumnVector} is
 * converted directly to the corresponding ESQL Block type.
 *
 * <p>Supports stripe-level split parallelism: {@link #discoverSplitRanges} exposes
 * per-stripe byte ranges, and {@link #readRange} restricts reading to stripes within
 * a given byte range via ORC's {@code Reader.Options.range()}.
 *
 * <p>Key features:
 * <ul>
 *   <li>Works with any StorageProvider (HTTP, S3, local) via {@link OrcStorageObjectAdapter}</li>
 *   <li>Efficient columnar reading with column projection</li>
 *   <li>Direct conversion from ORC VectorizedRowBatch to ESQL Page</li>
 *   <li>Stripe-level split parallelism for multi-stripe files</li>
 * </ul>
 */
public class OrcFormatReader implements RangeAwareFormatReader, NoConfigFormatReader, DynamicThresholdAware {

    private static final Logger LOGGER = LogManager.getLogger(OrcFormatReader.class);

    static final String ZSTD_IMPL_PROPERTY = "orc.compression.zstd.impl";
    static final String ZSTD_IMPL_JAVA = "java";
    private static final AtomicBoolean ZSTD_OVERRIDE_WARNED = new AtomicBoolean(false);

    static {
        ensureZstdCodecConfigured();
    }

    /**
     * Forces ORC's pure-Java ZSTD implementation (aircompressor, bundled via
     * esql-datasource-compression-libs) before orc-core's {@code WriterImpl.<clinit>} runs.
     * Without this, {@code WriterImpl.<clinit>} unconditionally calls
     * {@code com.github.luben.zstd.util.Native.load()} on the first {@code OrcCodecPool.getCodec()}
     * call for ANY compression codec (or writer creation even with {@code NONE}), throwing
     * {@link NoClassDefFoundError} (fatal {@link Error}) because {@code zstd-jni} is not shipped
     * in production.
     */
    @SuppressForbidden(reason = "orc-core WriterImpl.<clinit> only checks orc.compression.zstd.impl before loading zstd-jni")
    static void ensureZstdCodecConfigured() {
        String previous = System.getProperty(ZSTD_IMPL_PROPERTY);
        if (ZSTD_IMPL_JAVA.equalsIgnoreCase(previous) == false) {
            System.setProperty(ZSTD_IMPL_PROPERTY, ZSTD_IMPL_JAVA);
            if (previous != null && ZSTD_OVERRIDE_WARNED.compareAndSet(false, true)) {
                LOGGER.warn(
                    "Overriding [{}] from [{}] to [{}] because zstd-jni is not bundled",
                    ZSTD_IMPL_PROPERTY,
                    previous,
                    ZSTD_IMPL_JAVA
                );
            }
        }
    }

    private static final long MILLIS_PER_DAY = Duration.ofDays(1).toMillis();

    /**
     * Cache of parsed ORC tails ({@link OrcTail}), shared by this reader and every derived copy
     * ({@link #withPushedFilter}, {@link #withDynamicThreshold}, ...) so that producer threads
     * spawned from different derived instances still coalesce tail parses. The root instance is
     * created once per node by the format-reader registry, making this effectively a node-wide
     * cache without static state.
     */
    private final ParsedFooterCache<OrcTail> parsedFooters;

    /**
     * Cache of raw footer tail bytes, threaded into every {@link OrcStorageObjectAdapter} this
     * reader creates so suffix reads across phases hit memory instead of storage. Shares its
     * lifecycle with {@link #parsedFooters}.
     */
    private final FooterByteCache footerBytes;

    /**
     * Estimates the retained heap weight of a parsed ORC tail for the byte-weighted
     * {@link ParsedFooterCache}: the serialized tail buffer the {@link OrcTail} holds onto, plus a
     * fixed per-file overhead and per-stripe and per-type costs for the parsed protobuf structures
     * (mirroring the Parquet footer weigher's row-group/column model).
     */
    static long estimateTailWeightBytes(OrcTail tail) {
        long stripes = tail.getFooter().getStripesCount();
        long types = tail.getFooter().getTypesCount();
        // OrcTail retains the serialized tail buffer alongside the parsed structures, so a file with
        // large metadata/stripe-statistics sections costs far more than the parsed counts suggest.
        BufferChunk tailBuffer = tail.getTailBuffer();
        long serializedBytes = tailBuffer == null ? 0 : tailBuffer.getTotalLength();
        return 4096 + serializedBytes + stripes * 1024 + types * 512;
    }

    OrcTail parsedTailForTests(FooterByteCache.Key key) {
        return parsedFooters.get(key);
    }

    /** The footer byte cache shared by this reader and all readers derived from it. Test assertions only. */
    FooterByteCache footerBytesForTests() {
        return footerBytes;
    }

    @Override
    public double maxCacheFillRatio() {
        return Math.max(
            fillRatio(footerBytes.weightBytes(), footerBytes.maxWeightBytes()),
            fillRatio(parsedFooters.weightBytes(), parsedFooters.maxWeightBytes())
        );
    }

    private static double fillRatio(long weightBytes, long maxWeightBytes) {
        return maxWeightBytes > 0L ? (double) weightBytes / maxWeightBytes : 0.0;
    }

    private final BlockFactory blockFactory;
    private final SearchArgument pushedFilter;
    private final OrcPushedExpressions pushedExpressions;
    private final DynamicThreshold dynamicThreshold;
    /** Declared per-column date parse patterns (physical name &rarr; pattern); see {@link #withDeclaredDateFormats}. */
    private final Map<String, String> declaredDateFormats;
    /** Physical names of declared-type columns (licensed to narrow toward their target); see {@link #withDeclaredTypeColumns}. */
    private final Set<String> declaredTypeColumns;

    /**
     * Creates a root reader with footer caches sized from node {@link Settings}. This is the
     * production entry point used by the format-reader registry, which creates one root reader
     * per format per node; all derived copies share the root's caches.
     */
    public OrcFormatReader(Settings settings, BlockFactory blockFactory) {
        this(settings, blockFactory, null);
    }

    /**
     * Root reader with an optional {@link ExternalByteCache} (e.g., an SSD/disk cache); when
     * non-null, {@link FooterByteCache} delegates raw footer bytes directly and admits zero bytes
     * into JVM heap while {@link ParsedFooterCache} stays active.
     */
    public OrcFormatReader(Settings settings, BlockFactory blockFactory, @Nullable ExternalByteCache externalByteCache) {
        this(
            blockFactory,
            null,
            null,
            null,
            Map.of(),
            Set.of(),
            ParsedFooterCache.fromSettings(settings, OrcFormatReader::estimateTailWeightBytes),
            FooterByteCache.fromSettings(settings, externalByteCache)
        );
    }

    /**
     * Creates a reader with default-sized footer caches. Intended for tests; production code
     * goes through {@link #OrcFormatReader(Settings, BlockFactory)} so operators can size the
     * caches. Each reader built this way gets fresh caches, giving tests automatic isolation.
     */
    public OrcFormatReader(BlockFactory blockFactory) {
        this(
            blockFactory,
            null,
            null,
            null,
            Map.of(),
            Set.of(),
            ParsedFooterCache.fromSettings(Settings.EMPTY, OrcFormatReader::estimateTailWeightBytes),
            FooterByteCache.fromSettings(Settings.EMPTY)
        );
    }

    /**
     * The node-shared footer caches are always forwarded — never reallocated per copy — so copies
     * do not multiply their heap footprint.
     */
    private OrcFormatReader(
        BlockFactory blockFactory,
        SearchArgument pushedFilter,
        OrcPushedExpressions pushedExpressions,
        DynamicThreshold dynamicThreshold,
        Map<String, String> declaredDateFormats,
        Set<String> declaredTypeColumns,
        ParsedFooterCache<OrcTail> parsedFooters,
        FooterByteCache footerBytes
    ) {
        this.blockFactory = blockFactory;
        this.pushedFilter = pushedFilter;
        this.pushedExpressions = pushedExpressions;
        this.dynamicThreshold = dynamicThreshold;
        this.declaredDateFormats = declaredDateFormats;
        this.declaredTypeColumns = declaredTypeColumns;
        this.parsedFooters = parsedFooters;
        this.footerBytes = footerBytes;
    }

    @Override
    public FormatReader withPushedFilter(Object pushedFilter) {
        if (pushedFilter == null) {
            if (this.pushedFilter == null && this.pushedExpressions == null) {
                return this;
            }
            return new OrcFormatReader(
                blockFactory,
                null,
                null,
                dynamicThreshold,
                declaredDateFormats,
                declaredTypeColumns,
                parsedFooters,
                footerBytes
            );
        }
        if (pushedFilter instanceof SearchArgument sarg) {
            return new OrcFormatReader(
                this.blockFactory,
                sarg,
                null,
                dynamicThreshold,
                declaredDateFormats,
                declaredTypeColumns,
                parsedFooters,
                footerBytes
            );
        }
        if (pushedFilter instanceof OrcPushedExpressions exprs) {
            return new OrcFormatReader(
                this.blockFactory,
                null,
                exprs,
                dynamicThreshold,
                declaredDateFormats,
                declaredTypeColumns,
                parsedFooters,
                footerBytes
            );
        }
        return this;
    }

    @Override
    public FormatReader withDynamicThreshold(DynamicThreshold threshold) {
        return new OrcFormatReader(
            blockFactory,
            pushedFilter,
            pushedExpressions,
            threshold,
            declaredDateFormats,
            declaredTypeColumns,
            parsedFooters,
            footerBytes
        );
    }

    /**
     * Declared per-column date parse patterns, keyed by physical (file) column name. Consumed by the
     * string&rarr;datetime declared coercion ({@code DeclaredTypeCoercions}): a string column whose planner attribute
     * is {@code datetime} parses each value with this pattern (ISO default when absent). Native TIMESTAMP/DATE columns
     * carry their own encoding and never text-parse.
     */
    @Override
    public FormatReader withDeclaredDateFormats(Map<String, String> physicalNameToPattern) {
        if (physicalNameToPattern == null || physicalNameToPattern.isEmpty()) {
            return this;
        }
        return new OrcFormatReader(
            blockFactory,
            pushedFilter,
            pushedExpressions,
            dynamicThreshold,
            Map.copyOf(physicalNameToPattern),
            declaredTypeColumns,
            parsedFooters,
            footerBytes
        );
    }

    /**
     * The physical names of declared-type columns — the ones whose target type came from an explicit declaration and are
     * therefore licensed to coerce (including narrow) toward it. {@code validatePlannerTypesAgainstFile} keys its
     * whole-column incompatibility null-fill on this set: a declared column keeps the {@code DeclaredTypeCoercions}
     * escape, while an inferred column null-fills whenever the file type is not widening-compatible (a
     * {@code first_file_wins} cross-file clash must widen-or-null, never downcast).
     */
    @Override
    public FormatReader withDeclaredTypeColumns(Set<String> physicalDeclaredColumns) {
        if (physicalDeclaredColumns == null || physicalDeclaredColumns.isEmpty()) {
            return this;
        }
        return new OrcFormatReader(
            blockFactory,
            pushedFilter,
            pushedExpressions,
            dynamicThreshold,
            declaredDateFormats,
            Set.copyOf(physicalDeclaredColumns),
            parsedFooters,
            footerBytes
        );
    }

    @Override
    public OrcFormatReader withBlockFactory(@Nullable BlockFactory factory) {
        if (factory == null || factory == blockFactory) {
            return this;
        }
        // Footer caches stay the node instances created by the root constructor.
        return new OrcFormatReader(
            factory,
            pushedFilter,
            pushedExpressions,
            dynamicThreshold,
            declaredDateFormats,
            declaredTypeColumns,
            parsedFooters,
            footerBytes
        );
    }

    @Override
    public SourceMetadata metadata(StorageObject object) throws IOException {
        OrcStorageObjectAdapter fs = new OrcStorageObjectAdapter(object, footerBytes, blockFactory.breaker());
        Path path = new Path(object.path().toString());
        try (Reader reader = openReaderCached(fs, path)) {
            TypeDescription schema = reader.getSchema();
            List<DatasetField> attributes = convertOrcSchemaToAttributes(schema);
            SourceStatistics statistics = extractStatistics(reader, schema);
            return new SimpleSourceMetadata(attributes, formatName(), object.path().toString(), statistics, null);
        }
    }

    /**
     * Creates ORC reader options with consistent configuration.
     * <p>
     * Sets {@code useUTCTimestamp(true)} which is required for correct timestamp predicate
     * pushdown. This is a reader-level flag (not per-column) that controls how SargApplier
     * reads timestamp column statistics: {@code true} uses getMinimumUTC/getMaximumUTC,
     * {@code false} uses getMinimum/getMaximum which applies a local-timezone shift. Without
     * it, predicates against TIMESTAMP_INSTANT columns cause false stripe exclusions.
     * <p>
     * This is safe because the ORC files use TIMESTAMP_INSTANT (UTC-anchored) columns. If we
     * ever support files with plain TIMESTAMP columns (writer-local timezone), this flag would
     * incorrectly treat their statistics as UTC too — at that point we'd need per-column
     * evaluation by bypassing SearchArgument and reading stripe statistics directly (the Trino
     * approach).
     */
    private static OrcFile.ReaderOptions orcReaderOptions(OrcStorageObjectAdapter fs) {
        return OrcFile.readerOptions(new Configuration(false)).filesystem(fs).useUTCTimestamp(true);
    }

    /**
     * Opens an ORC {@link Reader} using the shared {@link #parsedFooters} cache so that the
     * tail (postscript + footer + types + stripe directory) is deserialized at most once per
     * {@code (path, length, version)} key. On a cache miss the loader parses the tail by opening a reader
     * once and extracting the {@link OrcTail} from its serialized footer buffer; the parsed result
     * is then handed to subsequent {@code OrcFile.createReader} calls via
     * {@link OrcFile.ReaderOptions#orcTail}. When ORC sees a pre-supplied tail it skips
     * {@code ReaderImpl.extractFileTail(FileSystem, Path, long)} and the associated remote read.
     */
    private Reader openReaderCached(OrcStorageObjectAdapter fs, Path path) throws IOException {
        return openReaderCached(fs, path, null);
    }

    private Reader openReaderCached(OrcStorageObjectAdapter fs, Path path, @Nullable OrcReaderCounters counters) throws IOException {
        OrcTail tail = loadTail(fs, path, counters);
        return OrcFile.createReader(path, orcReaderOptions(fs).orcTail(tail));
    }

    /**
     * Opens a reader once, extracts the parsed tail, then closes the reader. The OrcTail itself retains the serialized
     * buffer + parsed protobuf footer and is safe to share across threads (treated as immutable by all callers).
     * <p>
     * This deliberately parses the tail twice on a cache miss: once inside OrcFile.createReader (which calls the
     * protected ReaderImpl.extractFileTail(FileSystem, Path, long) to fetch and parse from storage) and once via the
     * public ReaderImpl.extractFileTail(ByteBuffer) to produce a shareable OrcTail. The single-parse alternative would
     * require re-implementing ORC's tail-fetch protocol (variable-length postscript, optional metadata sections,
     * version handling) outside the library — fragile across ORC versions. Since this only runs on the cold path
     * (first producer per file per TTL window), the second parse is a small cost that pays off as every subsequent
     * producer hits the cache and skips both the parse and the remote read entirely.
     */
    private OrcTail readTailFromStorage(OrcStorageObjectAdapter fs, Path path) throws IOException {
        try (Reader r = OrcFile.createReader(path, orcReaderOptions(fs))) {
            return ReaderImpl.extractFileTail(r.getSerializedFileFooter());
        }
    }

    /**
     * Loads the parsed ORC tail for {@code fs} via the shared {@link #parsedFooters} cache,
     * parsing on a cache miss. The first call for a given key opens an ORC reader (which parses
     * the tail) and immediately closes it after extracting the {@link OrcTail}; subsequent calls
     * reuse the cached tail.
     */
    private OrcTail loadTail(OrcStorageObjectAdapter fs, Path path, @Nullable OrcReaderCounters counters) throws IOException {
        // The loader runs only on a cache miss, so the flag distinguishes hit from miss.
        boolean[] missed = { false };
        try {
            OrcTail tail;
            if (fs.cacheKey() == null) {
                // An unversioned object has no key to cache under, so its tail is read from storage every time.
                missed[0] = true;
                try {
                    tail = readTailFromStorage(fs, path);
                } catch (IOException | RuntimeException e) {
                    // Mapped exactly as a failed cache load is, by the catch below.
                    throw new ExecutionException(e);
                }
            } else {
                tail = parsedFooters.getOrLoad(fs.cacheKey(), key -> {
                    missed[0] = true;
                    return readTailFromStorage(fs, path);
                });
            }
            if (counters != null) {
                counters.recordFooterCache(missed[0] == false);
            }
            return tail;
        } catch (ExecutionException e) {
            // The ORC library embeds the full storage URI in both its IOException ("Malformed ORC
            // file <uri>. ...") and RuntimeException messages. Log the full cause for server-side
            // diagnosis, but do not chain it: the caused_by chain is serialized into API responses
            // and would expose the storage URI to the caller. Only the object name appears in the
            // user-facing message.
            LOGGER.debug(() -> "ORC tail parse failure for [" + path.getName() + "]", e);
            Throwable re;
            try {
                re = ParsedFooterCache.rethrowStructural(e);
            } catch (IOException io) {
                rethrowTypedCause(io);
                throw new IOException("Failed to parse ORC tail for [" + path.getName() + "]: " + io.getClass().getSimpleName());
            }
            rethrowTypedCause(re);
            throw new IOException("Failed to parse ORC tail for [" + path.getName() + "]: " + re.getClass().getSimpleName());
        }
    }

    /**
     * ORC's {@code ReaderImpl.extractFileTail} catches {@code Throwable} and wraps non-I/O
     * failures (including {@link CircuitBreakingException} from async buffer allocation and
     * {@link EsRejectedExecutionException} from concurrency budgets) in {@link IOException}.
     * Re-surface those typed failures detached from any storage-path-bearing wrapper.
     */
    private static void rethrowTypedCause(Throwable t) {
        if (ExceptionsHelper.unwrap(t, CircuitBreakingException.class) instanceof CircuitBreakingException cbe) {
            throw new CircuitBreakingException(cbe.getMessage(), cbe.getBytesWanted(), cbe.getByteLimit(), cbe.getDurability());
        }
        if (ExceptionsHelper.unwrap(t, ElasticsearchException.class) instanceof ElasticsearchException ese) {
            throw ExternalFailures.detach(ese);
        }
        if (ExceptionsHelper.unwrap(t, EsRejectedExecutionException.class) instanceof EsRejectedExecutionException rejected) {
            throw ExternalFailures.detach(rejected);
        }
    }

    private static SourceStatistics extractStatistics(Reader reader, TypeDescription schema) {
        long rowCount = reader.getNumberOfRows();
        long sizeInBytes = reader.getContentLength();
        long unitCount = reader.getStripes().size();
        ColumnStatistics[] orcStats = reader.getStatistics();

        // Walk every dotted leaf the flattener emits, publishing stats at the same names the
        // planner sees as ESQL attributes. Without this, only top-level entries land in the
        // map and nested-leaf aggregate pushdown (e.g. MIN(event.id)) silently degrades.
        // STRUCT intermediates are skipped by walkDottedLeaves — their ColumnStatistics carry
        // no useful min/max (they aggregate child statistics into the parent's id) and they
        // bind to no ESQL attribute. Truncated over-cap groups are also skipped: the flattener
        // emits them as a single UNSUPPORTED attribute that the planner never reads stats for.
        Map<String, SourceStatistics.ColumnStatistics> columnStats = new HashMap<>();
        walkDottedLeaves(schema, (dottedPath, type, truncated) -> {
            if (truncated) {
                return;
            }
            collectLeafStatistics(type, dottedPath, rowCount, orcStats, columnStats);
        });

        return new SourceStatistics() {
            @Override
            public OptionalLong rowCount() {
                return OptionalLong.of(rowCount);
            }

            @Override
            public OptionalLong sizeInBytes() {
                return OptionalLong.of(sizeInBytes);
            }

            @Override
            public OptionalLong readableUnitCount() {
                return OptionalLong.of(unitCount);
            }

            @Override
            public Optional<Map<String, SourceStatistics.ColumnStatistics>> columnStatistics() {
                return columnStats.isEmpty() ? Optional.empty() : Optional.of(columnStats);
            }
        };
    }

    /**
     * Publishes ORC column statistics for a single non-STRUCT leaf at its dotted attribute name.
     * Called from {@link #extractStatistics} via {@link #walkDottedLeaves}, so the keys match
     * exactly what {@link #convertOrcSchemaToAttributes} produces and the planner looks up.
     *
     * <p>MAP/LIST&lt;STRUCT&gt;/UNION leaves are still emitted with whatever ColumnStatistics ORC
     * computed for them — the planner sees those as UNSUPPORTED attributes and never reads the
     * stats, but emitting them does no harm and keeps this helper unconditional.
     */
    private static void collectLeafStatistics(
        TypeDescription type,
        String dottedPath,
        long rowCount,
        ColumnStatistics[] orcStats,
        Map<String, SourceStatistics.ColumnStatistics> out
    ) {
        int colId = type.getId();
        if (colId >= orcStats.length) {
            return;
        }
        ColumnStatistics cs = orcStats[colId];
        long totalValues = cs.getNumberOfValues();
        long nullCount = rowCount - totalValues;
        // Primitive leaves: getNumberOfValues() is the row-level non-null count. LIST/MAP report
        // element counts, which are not a valid COUNT(col) / matchableColumn value_count.
        final OptionalLong valueCount = type.getCategory().isPrimitive() ? OptionalLong.of(totalValues) : OptionalLong.empty();
        Object minVal = extractOrcMin(cs);
        Object maxVal = extractOrcMax(cs);
        long decodedBytes = decodedColumnBytes(cs);

        out.put(dottedPath, new SourceStatistics.ColumnStatistics() {
            @Override
            public OptionalLong nullCount() {
                return OptionalLong.of(nullCount);
            }

            @Override
            public OptionalLong valueCount() {
                return valueCount;
            }

            @Override
            public OptionalLong distinctCount() {
                return OptionalLong.empty();
            }

            @Override
            public Optional<Object> minValue() {
                return Optional.ofNullable(minVal);
            }

            @Override
            public Optional<Object> maxValue() {
                return Optional.ofNullable(maxVal);
            }

            @Override
            public OptionalLong sizeInBytes() {
                return decodedBytes >= 0 ? OptionalLong.of(decodedBytes) : OptionalLong.empty();
            }
        });
    }

    /**
     * The column's bytes once decoded where ORC records them, rather than its bytes on disk: ORC compresses and encodes
     * strings (dictionary, run-length), so the on-disk size can be a small fraction of the values a reader copies into
     * blocks. Strings and binaries have their summed lengths (zero is a real size for empty or all-null values); other types
     * fall back to the on-disk size, which the planner only uses as a floor for a fixed-width type, and {@code -1} when
     * ORC recorded none.
     */
    static long decodedColumnBytes(ColumnStatistics cs) {
        if (cs instanceof StringColumnStatistics strings) {
            return strings.getSum();
        }
        if (cs instanceof BinaryColumnStatistics binaries) {
            return binaries.getSum();
        }
        long bytesOnDisk = cs.getBytesOnDisk();
        return bytesOnDisk > 0 ? bytesOnDisk : -1L;
    }

    private static Object extractOrcMin(ColumnStatistics cs) {
        if (cs instanceof IntegerColumnStatistics intStats) {
            return intStats.getMinimum();
        } else if (cs instanceof DoubleColumnStatistics dblStats) {
            double min = dblStats.getMinimum();
            return Double.isNaN(min) ? null : (Object) min;
        } else if (cs instanceof StringColumnStatistics strStats) {
            return strStats.getMinimum();
        }
        return null;
    }

    private static Object extractOrcMax(ColumnStatistics cs) {
        if (cs instanceof IntegerColumnStatistics intStats) {
            return intStats.getMaximum();
        } else if (cs instanceof DoubleColumnStatistics dblStats) {
            double max = dblStats.getMaximum();
            return Double.isNaN(max) ? null : (Object) max;
        } else if (cs instanceof StringColumnStatistics strStats) {
            return strStats.getMaximum();
        }
        return null;
    }

    @Override
    public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
        List<String> projectedColumns = context.projectedColumns();
        int batchSize = context.batchSize();
        int rowLimit = context.rowLimit();
        OrcReaderCounters counters = context.readCounters() instanceof OrcReaderCounters c ? c : null;

        OrcStorageObjectAdapter fs = new OrcStorageObjectAdapter(object, footerBytes, blockFactory.breaker());
        Path path = new Path(object.path().toString());
        long footerStartNanos = System.nanoTime();
        Reader reader = openReaderCached(fs, path, counters);
        TypeDescription schema = reader.getSchema();
        List<DatasetField> attributes = context.readSchema() != null ? context.readSchema() : convertOrcSchemaToAttributes(schema);

        List<DatasetField> projectedAttributes = resolveProjection(attributes, projectedColumns);
        boolean[] include = buildIncludeMask(schema, projectedColumns);

        Reader.Options readOptions = configureReadOptions(reader, batchSize, include, schema, counters);
        long stripeCount = reader.getStripes().size();
        int totalColumns = schema.getFieldNames().size();
        if (counters != null) {
            counters.addFooterRead(System.nanoTime() - footerStartNanos, sizeOrZero(object), stripeCount);
            counters.addStripesTotal(stripeCount);
            counters.setColumnCounts(countProjected(include, totalColumns), totalColumns);
        }
        RecordReader rows = reader.rows(readOptions);

        CloseableIterator<Page> iter;
        long rowBatchBytes = 0;
        try {
            rowBatchBytes = chargeRowBatch(blockFactory, schema, batchSize);
            iter = new OrcPageIterator(
                reader,
                rows,
                schema,
                projectedAttributes,
                batchSize,
                rowBatchBytes,
                blockFactory,
                StripeSkipTable.build(reader, schema, dynamicThreshold, 0L, Long.MAX_VALUE, declaredDateFormats, declaredTypeColumns),
                counters,
                declaredDateFormats,
                declaredTypeColumns,
                object.path().objectName(),
                resolveErrorPolicy(context.errorPolicy()),
                context.informationalWarningSink(),
                context.sharedErrorBudget(),
                0L,
                Long.MAX_VALUE
            );
        } catch (Exception e) {
            blockFactory.breaker().addWithoutBreaking(-rowBatchBytes);
            IOUtils.closeWhileHandlingException(rows, reader);
            throw e;
        }
        return rowLimit != NO_LIMIT ? new RowLimitingIterator(iter, rowLimit) : iter;
    }

    private static int countProjected(boolean[] include, int totalColumns) {
        if (include == null) {
            return totalColumns;
        }
        int n = 0;
        for (int i = 1; i < include.length; i++) {
            if (include[i]) {
                n++;
            }
        }
        return n;
    }

    @Override
    public List<SplitRange> discoverSplitRanges(StorageObject object) throws IOException {
        OrcStorageObjectAdapter fs = new OrcStorageObjectAdapter(object, footerBytes, blockFactory.breaker());
        Path path = new Path(object.path().toString());
        try (Reader reader = openReaderCached(fs, path)) {
            List<StripeInformation> stripes = reader.getStripes();
            if (stripes.isEmpty()) {
                return List.of();
            }
            List<StripeStatistics> stripeStats = reader.getStripeStatistics();
            TypeDescription schema = reader.getSchema();
            if (stripes.size() == 1) {
                StripeInformation stripe = stripes.getFirst();
                Map<String, Object> stats = stripeStats.isEmpty() == false
                    ? buildStripeStats(stripe, stripeStats.getFirst(), schema)
                    : Map.of();
                return List.of(new SplitRange(stripe.getOffset(), stripe.getLength(), stats));
            }
            List<SplitRange> ranges = new ArrayList<>(stripes.size());
            for (int i = 0; i < stripes.size(); i++) {
                StripeInformation stripe = stripes.get(i);
                Map<String, Object> stats = (i < stripeStats.size()) ? buildStripeStats(stripe, stripeStats.get(i), schema) : Map.of();
                ranges.add(new SplitRange(stripe.getOffset(), stripe.getLength(), stats));
            }
            return ranges;
        }
    }

    private static Map<String, Object> buildStripeStats(StripeInformation stripe, StripeStatistics stats, TypeDescription schema) {
        Map<String, Object> map = new HashMap<>();
        map.put(SourceStatisticsSerializer.STATS_ROW_COUNT, stripe.getNumberOfRows());
        map.put(SourceStatisticsSerializer.STATS_SIZE_BYTES, stripe.getLength());
        List<String> fieldNames = schema.getFieldNames();
        List<TypeDescription> children = schema.getChildren();
        ColumnStatistics[] colStats = stats.getColumnStatistics();
        for (int i = 0; i < fieldNames.size(); i++) {
            String colName = fieldNames.get(i);
            int colId = children.get(i).getId();
            if (colId >= colStats.length) {
                continue;
            }
            ColumnStatistics cs = colStats[colId];
            if (cs == null) {
                continue;
            }
            long totalValues = cs.getNumberOfValues();
            long nullCount = stripe.getNumberOfRows() - totalValues;
            map.put(SourceStatisticsSerializer.columnNullCountKey(colName), nullCount);
            if (children.get(i).getCategory().isPrimitive()) {
                map.put(SourceStatisticsSerializer.columnValueCountKey(colName), totalValues);
            }
            long columnSizeBytes = decodedColumnBytes(cs);
            if (columnSizeBytes >= 0) {
                map.put(SourceStatisticsSerializer.columnSizeBytesKey(colName), columnSizeBytes);
            }
            Object minVal = extractOrcMin(cs);
            Object maxVal = extractOrcMax(cs);
            if (minVal != null) {
                map.put(SourceStatisticsSerializer.columnMinKey(colName), minVal);
            }
            if (maxVal != null) {
                map.put(SourceStatisticsSerializer.columnMaxKey(colName), maxVal);
            }
        }
        return Map.copyOf(map);
    }

    /**
     * Reads only the stripes whose byte range falls within {@code [rangeStart, rangeEnd)}.
     * The context's errorPolicy governs declared-coercion failures (fail_fast propagates,
     * anything else warns + nulls the cell); structural errors (corrupt stripe, bad tail) always
     * fail the read regardless of policy.
     */
    @Override
    public CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) throws IOException {
        long rangeStart = context.rangeStart();
        long rangeEnd = context.rangeEnd();
        List<String> projectedColumns = context.projectedColumns();
        int batchSize = context.batchSize();
        List<DatasetField> resolvedAttributes = context.resolvedAttributes();
        OrcReaderCounters counters = context.readCounters() instanceof OrcReaderCounters c ? c : null;

        if (rangeEnd <= rangeStart) {
            throw new IllegalArgumentException("rangeEnd [" + rangeEnd + "] must be greater than rangeStart [" + rangeStart + "]");
        }
        OrcStorageObjectAdapter fs = new OrcStorageObjectAdapter(object, footerBytes, blockFactory.breaker());
        Path path = new Path(object.path().toString());
        // Tail resolution order, mirroring the parquet reader:
        // 1. context.fileContext() — per-producer fast path, single-writer/single-reader, no map
        // lookup; carries the parsed tail across successive splits of the same file on one
        // thread.
        // 2. parsedFooters: reader-shared cache keyed by (path, length, version); shared across producer
        // threads and across queries within the access TTL.
        long footerStartNanos = System.nanoTime();
        OrcTail tail;
        if (context.fileContext() instanceof OrcTail cached) {
            tail = cached;
        } else {
            tail = loadTail(fs, path, counters);
            context.setFileContext(tail);
        }
        Reader reader = OrcFile.createReader(path, orcReaderOptions(fs).orcTail(tail));
        TypeDescription schema = reader.getSchema();

        final List<DatasetField> attributes = resolvedAttributes != null && resolvedAttributes.isEmpty() == false
            ? resolvedAttributes
            : convertOrcSchemaToAttributes(schema);

        List<DatasetField> projectedAttributes = resolveProjection(attributes, projectedColumns);
        boolean[] include = buildIncludeMask(schema, projectedColumns);

        Reader.Options readOptions = configureReadOptions(reader, batchSize, include, schema, counters);
        readOptions.range(rangeStart, rangeEnd - rangeStart);
        long stripesInRange = countStripesInRange(reader, rangeStart, rangeEnd);
        long stripesInFile = reader.getStripes().size();
        int totalColumns = schema.getFieldNames().size();
        if (counters != null) {
            counters.addFooterRead(System.nanoTime() - footerStartNanos, sizeOrZero(object), stripesInFile);
            counters.addStripesTotal(stripesInRange);
            counters.setColumnCounts(countProjected(include, totalColumns), totalColumns);
        }
        RecordReader rows = reader.rows(readOptions);

        long rowBatchBytes = 0;
        try {
            rowBatchBytes = chargeRowBatch(blockFactory, schema, batchSize);
            return new OrcPageIterator(
                reader,
                rows,
                schema,
                projectedAttributes,
                batchSize,
                rowBatchBytes,
                blockFactory,
                StripeSkipTable.build(reader, schema, dynamicThreshold, rangeStart, rangeEnd, declaredDateFormats, declaredTypeColumns),
                counters,
                declaredDateFormats,
                declaredTypeColumns,
                object.path().objectName(),
                resolveErrorPolicy(context.errorPolicy()),
                context.informationalWarningSink(),
                context.sharedErrorBudget(),
                rangeStart,
                rangeEnd
            );
        } catch (Exception e) {
            blockFactory.breaker().addWithoutBreaking(-rowBatchBytes);
            IOUtils.closeWhileHandlingException(rows, reader);
            throw e;
        }
    }

    /**
     * Charges the ORC row batch to the request breaker before it is allocated. ORC sizes the batch's column vectors for the
     * file's whole schema, projected or not, so its size is {@code batchSize} times the schema's width, and a large
     * {@code page_size} on a wide schema would otherwise allocate it untracked. The estimate counts the vector arrays
     * (values, or offsets and lengths), not the data that ORC grows lazily while decoding. Returns the bytes charged.
     */
    private static long chargeRowBatch(BlockFactory blockFactory, TypeDescription schema, int batchSize) {
        // The root struct has no vector of its own: its children are the batch's columns, next to a 4-byte selection index.
        long perRow = Integer.BYTES;
        if (schema.getCategory() == TypeDescription.Category.STRUCT) {
            for (TypeDescription child : schema.getChildren()) {
                perRow += estimateRowBatchBytesPerRow(child);
            }
        } else {
            perRow += estimateRowBatchBytesPerRow(schema);
        }
        long bytes = Math.multiplyExact((long) batchSize, perRow);
        blockFactory.breaker().addEstimateBytesAndMaybeBreak(bytes, "orc_row_batch");
        return bytes;
    }

    /**
     * Vector bytes one row occupies across {@code type} and its children: the value slot (8 bytes, 16 for references,
     * list offsets and lengths, and timestamps, 48 for decimals' per-row objects, none for a nested struct, whose vector
     * only has children) plus the null flag.
     */
    static long estimateRowBatchBytesPerRow(TypeDescription type) {
        long bytes = switch (type.getCategory()) {
            case DECIMAL -> 48L;
            case STRING, VARCHAR, CHAR, BINARY, TIMESTAMP, TIMESTAMP_INSTANT, Geometry, Geography, LIST, MAP -> 16L;
            case BOOLEAN, BYTE, SHORT, INT, LONG, FLOAT, DOUBLE, DATE -> 8L;
            case UNION -> 4L;
            case STRUCT -> 0L;
        } + 1L;
        for (TypeDescription child : type.getChildren() == null ? List.<TypeDescription>of() : type.getChildren()) {
            bytes += estimateRowBatchBytesPerRow(child);
        }
        return bytes;
    }

    /** Returns {@code object.length()} if known, or 0 when unavailable. Best-effort sizing for
     *  the {@code footer_size_bytes} counter; never throws. */
    private static long sizeOrZero(StorageObject object) {
        try {
            long len = object.length();
            return len >= 0 ? len : 0;
        } catch (IOException e) {
            return 0;
        }
    }

    /** Counts stripes whose offset falls in {@code [rangeStart, rangeEnd)} — matches ORC's
     *  range-based read selection. */
    private static long countStripesInRange(Reader reader, long rangeStart, long rangeEnd) {
        long n = 0;
        for (StripeInformation stripe : reader.getStripes()) {
            long off = stripe.getOffset();
            if (off >= rangeStart && off < rangeEnd) {
                n++;
            }
        }
        return n;
    }

    private static List<DatasetField> resolveProjection(List<DatasetField> attributes, List<String> projectedColumns) {
        if (projectedColumns == null || projectedColumns.isEmpty()) {
            return attributes;
        }
        List<DatasetField> projected = new ArrayList<>();
        Map<String, DatasetField> attributeMap = new HashMap<>();
        for (DatasetField attr : attributes) {
            attributeMap.put(attr.name(), attr);
        }
        for (String columnName : projectedColumns) {
            if (ColumnExtractor.ROW_POSITION_COLUMN.equals(columnName)) {
                // Synthetic file-global row index, not an ORC column. Typed LONG (not NULL) so the
                // producer pipeline reads it as a LongBlock; OrcPageIterator fills it from
                // RecordReader.getRowNumber() rather than from the ORC vectors.
                projected.add(SyntheticColumns.newRowPositionAttribute());
                continue;
            }
            DatasetField attr = attributeMap.get(columnName);
            projected.add(attr != null ? attr : DatasetField.value(columnName, DataType.NULL, true));
        }
        return projected;
    }

    /**
     * Builds the ORC include mask for a projection. Resolution is path-aware:
     * <ol>
     *   <li>Exact match against a top-level field name in {@code schema} (preserves files whose
     *       top-level fields literally contain a dot).</li>
     *   <li>Otherwise, the projected name is interpreted as a dotted path and looked up against
     *       the flattened dotted-name map.</li>
     * </ol>
     * ORC's {@code Reader.Options#include} requires every STRUCT ancestor ID to be set for a
     * nested leaf to be read; this method propagates the include flag up the ancestor chain.
     */
    private static boolean[] buildIncludeMask(TypeDescription schema, List<String> projectedColumns) {
        if (projectedColumns == null || projectedColumns.isEmpty()) {
            return null;
        }
        Map<String, Integer> topLevelToIndex = new HashMap<>();
        List<String> fieldNames = schema.getFieldNames();
        for (int i = 0; i < fieldNames.size(); i++) {
            topLevelToIndex.put(fieldNames.get(i), i);
        }
        Map<String, TypeDescription> dottedNameToType = buildDottedNameToType(schema);
        // Per-type parent index built lazily so we only pay it for nested resolution.
        Map<Integer, TypeDescription> idToParent = null;
        boolean[] include = new boolean[schema.getMaximumId() + 1];
        include[0] = true;
        for (String columnName : projectedColumns) {
            Integer idx = topLevelToIndex.get(columnName);
            if (idx != null) {
                TypeDescription child = schema.getChildren().get(idx);
                includeColumnForType(include, child);
                continue;
            }
            TypeDescription leaf = dottedNameToType.get(columnName);
            if (leaf == null) {
                continue;
            }
            if (idToParent == null) {
                idToParent = new HashMap<>();
                indexParents(schema, idToParent);
            }
            includeColumnForType(include, leaf);
            // Walk up the STRUCT ancestor chain.
            TypeDescription parent = idToParent.get(leaf.getId());
            while (parent != null && parent != schema) {
                include[parent.getId()] = true;
                parent = idToParent.get(parent.getId());
            }
        }
        return include;
    }

    private static void indexParents(TypeDescription parent, Map<Integer, TypeDescription> out) {
        List<TypeDescription> children = parent.getChildren();
        if (children == null) {
            return;
        }
        for (TypeDescription child : children) {
            out.put(child.getId(), parent);
            indexParents(child, out);
        }
    }

    private Reader.Options configureReadOptions(
        Reader reader,
        int batchSize,
        boolean[] include,
        TypeDescription schema,
        @Nullable OrcReaderCounters counters
    ) {
        Reader.Options readOptions = reader.options().rowBatchSize(batchSize);
        if (include != null) {
            readOptions.include(include);
        }
        SearchArgument resolvedFilter = resolveSearchArgument(schema);
        if (resolvedFilter != null) {
            List<PredicateLeaf> leaves = resolvedFilter.getLeaves();
            LinkedHashSet<String> nameSet = new LinkedHashSet<>(leaves.size());
            for (PredicateLeaf leaf : leaves) {
                nameSet.add(leaf.getColumnName());
            }
            readOptions.searchArgument(resolvedFilter, nameSet.toArray(new String[0]));
            if (counters != null) {
                counters.markPredicatePushdownUsed();
                counters.addPredicateColumns(nameSet);
            }
        }
        return readOptions;
    }

    /**
     * Include a column and its children in the ORC read mask.
     * For LIST and MAP types, recurses into children so list/map element data is read.
     * For scalars and other types, only the type itself is included.
     */
    private static void includeColumnForType(boolean[] include, TypeDescription type) {
        include[type.getId()] = true;
        var category = type.getCategory();
        if (category == TypeDescription.Category.LIST || category == TypeDescription.Category.MAP) {
            for (TypeDescription child : type.getChildren()) {
                includeColumnForType(include, child);
            }
        }
    }

    /**
     * Resolves the SearchArgument to use for a given file. If deferred expressions are present,
     * builds the SearchArgument using the actual file schema for correct DATE/DECIMAL mapping.
     */
    private SearchArgument resolveSearchArgument(TypeDescription schema) {
        if (pushedFilter != null) {
            return pushedFilter;
        }
        if (pushedExpressions != null) {
            // Columns whose declared coercion can decode a present cell to null — IS NULL must not push over them.
            Set<String> decodeCanNull = new java.util.HashSet<>(declaredDateFormats.keySet());
            decodeCanNull.addAll(declaredTypeColumns);
            return pushedExpressions.toSearchArgument(schema, decodeCanNull);
        }
        return null;
    }

    @Override
    public FilterPushdownSupport filterPushdownSupport() {
        return new OrcFilterPushdownSupport();
    }

    /**
     * ORC keeps dropping rows for {@code skip_row} with a SearchArgument pushed into it, so it opts into the
     * pushdown the SPI withholds by default.
     * <p>
     * Two properties earn that: the reader has a single decode path — {@code convertToPage} always runs
     * {@code ColumnarRowDropHelper#filterBlocks} — and it never calls {@code OrcFile.ReaderOptions#setRowFilter},
     * so a SearchArgument prunes whole stripes and row-index ranges but never individual rows inside a batch.
     * Batch coordinates therefore stay intact and the positions the coercion reports still address the blocks
     * the helper compacts. A future row-level ORC predicate path would break both and must revisit this
     * answer; {@code OrcFormatReaderTests#testDropsRowsUnderPushedFilter} demonstrates the drop under a real
     * pushed SearchArgument rather than leaving it asserted.
     */
    @Override
    public boolean dropsRowsUnderPushedFilter() {
        return true;
    }

    @Override
    public AggregatePushdownSupport aggregatePushdownSupport() {
        return new OrcAggregatePushdownSupport();
    }

    @Override
    public boolean supportsWholeFileCompression() {
        return false;
    }

    @Override
    public String formatName() {
        return "orc";
    }

    /** Mirrors the Parquet reader: a {@code null} context policy falls back to {@link #defaultErrorPolicy()}. */
    private ErrorPolicy resolveErrorPolicy(@Nullable ErrorPolicy contextPolicy) {
        return contextPolicy != null ? contextPolicy : defaultErrorPolicy();
    }

    @Override
    public FormatReadCounters newReadCounters() {
        return new OrcReaderCounters();
    }

    @Override
    public List<String> fileExtensions() {
        return List.of(".orc");
    }

    @Override
    public RowPositionStrategy rowPositionStrategy() {
        // OrcPageIterator fills the {@code _rowPosition} slot natively from
        // {@code RecordReader#getRowNumber()}; nothing for the dispatcher to splice.
        return PassThroughRowPositionStrategy.INSTANCE;
    }

    @Override
    public void close() throws IOException {
        // No resources to close at the reader level
    }

    /**
     * Maximum recursion depth for nested STRUCT flattening; mirrors
     * the Parquet reader's depth limit. Groups deeper than the cap
     * surface as a single UNSUPPORTED attribute and a DEBUG log line.
     *
     * <p>Depth counts from 1 at the schema's top-level children, so the deepest reachable
     * group is at depth {@code MAX_STRUCT_FLATTENING_DEPTH}. The Parquet flattener uses the
     * same convention so the two formats accept the same set of valid paths.
     */
    static final int MAX_STRUCT_FLATTENING_DEPTH = 64;

    /**
     * Recursively converts an ORC {@link TypeDescription} into {@link DatasetField}s, flattening
     * nested STRUCT fields into dotted attribute names (e.g. {@code event.action}). Primitive and
     * LIST-of-primitive fields emit at their parent's dotted path; MAP, LIST&lt;STRUCT&gt;, UNION,
     * and anything else not understood surface as a single {@link DataType#UNSUPPORTED} attribute
     * at the field's dotted path.
     *
     * <p>Recursion is bounded by {@link #MAX_STRUCT_FLATTENING_DEPTH}; groups deeper than the cap
     * are emitted as a single UNSUPPORTED attribute and a DEBUG log line is recorded.
     *
     * <p>Resolution rule for dotted projected names (see {@link #buildIncludeMask}): exact
     * top-level match against the file schema is attempted first, then dotted-path traversal.
     * This preserves files whose top-level field literally contains a dot.
     *
     * <p>ORC's {@link TypeDescription} carries no schema-level non-null guarantee — every column is
     * nullable at the schema level (per-file non-null observations live in footer column statistics,
     * not in the type itself). Fields are built nullable so downstream planner
     * rules (e.g. {@code Coalesce} simplification, {@code IS NULL}/{@code IS NOT NULL} rewriting)
     * don't drop legitimate null rows based on a wrong type-level assumption.
     */
    private static List<DatasetField> convertOrcSchemaToAttributes(TypeDescription schema) {
        List<DatasetField> attributes = new ArrayList<>();
        walkDottedLeaves(schema, (dottedPath, type, truncated) -> {
            if (truncated) {
                LOGGER.debug(
                    "ORC field [{}] exceeds STRUCT flattening depth cap [{}]; emitting as UNSUPPORTED",
                    dottedPath,
                    MAX_STRUCT_FLATTENING_DEPTH
                );
                attributes.add(DatasetField.value(dottedPath, DataType.UNSUPPORTED, true));
            } else {
                attributes.add(DatasetField.value(dottedPath, convertOrcTypeToEsql(type), true));
            }
        });
        return attributes;
    }

    private static DataType convertOrcTypeToEsql(TypeDescription orcType) {
        return switch (orcType.getCategory()) {
            case BOOLEAN -> DataType.BOOLEAN;
            case BYTE, SHORT, INT -> DataType.INTEGER;
            case LONG -> DataType.LONG;
            case FLOAT, DOUBLE -> DataType.DOUBLE;
            case STRING, VARCHAR, CHAR -> DataType.KEYWORD;
            case TIMESTAMP, TIMESTAMP_INSTANT -> DataType.DATETIME;
            case DATE -> DataType.DATETIME;
            case DECIMAL -> DataType.DOUBLE;
            case LIST -> convertOrcTypeToEsql(orcType.getChildren().get(0));
            // BINARY holds arbitrary bytes (KEYWORD would assume valid UTF-8), and MAP/STRUCT/UNION and the
            // geospatial types have no scalar ESQL equivalent, so all map to UNSUPPORTED. They are enumerated
            // explicitly so that default is reserved for a genuinely unexpected ORC category (a future enum constant).
            case BINARY, MAP, STRUCT, UNION, Geometry, Geography -> DataType.UNSUPPORTED;
            default -> throw new IllegalArgumentException("Unexpected ORC type category: " + orcType.getCategory());
        };
    }

    /**
     * Builds a map from dotted attribute names to the corresponding leaf (or truncated-group) ORC
     * {@link TypeDescription}, mirroring the flattening done in {@link #convertOrcSchemaToAttributes}.
     * Used by {@link #buildIncludeMask} and {@link OrcPageIterator} to walk struct vectors.
     */
    private static Map<String, TypeDescription> buildDottedNameToType(TypeDescription schema) {
        Map<String, TypeDescription> map = new HashMap<>();
        walkDottedLeaves(schema, (dottedPath, type, truncated) -> map.put(dottedPath, type));
        return map;
    }

    /**
     * Walks {@code schema}'s STRUCT children and invokes {@code visitor} once per dotted-path
     * leaf, with {@code truncated == true} when the depth cap stops recursion (the visitor sees
     * the surviving group as the leaf type). Single source of truth for the flattening shape so
     * {@link #convertOrcSchemaToAttributes} and {@link #buildDottedNameToType} stay in sync.
     */
    @FunctionalInterface
    private interface DottedLeafVisitor {
        void visit(String dottedPath, TypeDescription type, boolean truncated);
    }

    private static void walkDottedLeaves(TypeDescription schema, DottedLeafVisitor visitor) {
        List<String> fieldNames = schema.getFieldNames();
        List<TypeDescription> children = schema.getChildren();
        for (int i = 0; i < fieldNames.size(); i++) {
            walkDottedLeaves(children.get(i), fieldNames.get(i), 1, visitor);
        }
    }

    private static void walkDottedLeaves(TypeDescription type, String dottedPath, int depth, DottedLeafVisitor visitor) {
        if (depth > MAX_STRUCT_FLATTENING_DEPTH) {
            visitor.visit(dottedPath, type, true);
            return;
        }
        if (type.getCategory() == TypeDescription.Category.STRUCT) {
            List<String> childNames = type.getFieldNames();
            List<TypeDescription> children = type.getChildren();
            for (int i = 0; i < childNames.size(); i++) {
                walkDottedLeaves(children.get(i), dottedPath + "." + childNames.get(i), depth + 1, visitor);
            }
            return;
        }
        visitor.visit(dottedPath, type, false);
    }

    private static final class StripeSkipTable {
        private final DynamicThreshold threshold;
        private final long[] startRows;
        private final boolean[] active;
        private final boolean[] hasStats;
        private final boolean[] nullOnly;
        private final long[] nullCounts;
        private final long[] rawMins;
        private final long[] rawMaxs;
        // Populated instead of rawMins/rawMaxs when the threshold is BYTES_REF (keyword/text).
        private final BytesRef[] rawMinBytes;
        private final BytesRef[] rawMaxBytes;

        private StripeSkipTable(
            DynamicThreshold threshold,
            long[] startRows,
            boolean[] active,
            boolean[] hasStats,
            boolean[] nullOnly,
            long[] nullCounts,
            long[] rawMins,
            long[] rawMaxs,
            BytesRef[] rawMinBytes,
            BytesRef[] rawMaxBytes
        ) {
            this.threshold = threshold;
            this.startRows = startRows;
            this.active = active;
            this.hasStats = hasStats;
            this.nullOnly = nullOnly;
            this.nullCounts = nullCounts;
            this.rawMins = rawMins;
            this.rawMaxs = rawMaxs;
            this.rawMinBytes = rawMinBytes;
            this.rawMaxBytes = rawMaxBytes;
        }

        static StripeSkipTable build(
            Reader reader,
            TypeDescription schema,
            DynamicThreshold threshold,
            long rangeStart,
            long rangeEnd,
            Map<String, String> declaredDateFormats,
            Set<String> declaredTypeColumns
        ) throws IOException {
            if (threshold == null) {
                return null;
            }
            // A declared format or retype makes the sort column decode into a unit the raw stripe stats are NOT in
            // (epoch_second scales x1000), so a raw-vs-decoded dominance compare would drop the true extreme. This
            // rail holds raw stats and does not convert, so decline the skip for such a column — mirroring the
            // parquet threshold rail (sortColumnIsTemporal ? null : raw). Latent today: OrcFormatReader is not
            // ColumnExtractorAware, so no dynamic threshold is installed in production; this guards the day it is.
            String sortCol = threshold.columnName();
            if (declaredDateFormats.containsKey(sortCol) || declaredTypeColumns.contains(sortCol)) {
                return null;
            }
            TypeDescription sortType = buildDottedNameToType(schema).get(threshold.columnName());
            if (sortType == null) {
                return null;
            }
            List<StripeInformation> stripes = reader.getStripes();
            List<StripeStatistics> stripeStats = reader.getStripeStatistics();
            if (stripes.isEmpty() || stripeStats.isEmpty()) {
                return null;
            }
            boolean bytesRef = threshold.elementType() == ElementType.BYTES_REF;
            long[] startRows = new long[stripes.size() + 1];
            boolean[] active = new boolean[stripes.size()];
            boolean[] hasStats = new boolean[stripes.size()];
            boolean[] nullOnly = new boolean[stripes.size()];
            long[] nullCounts = new long[stripes.size()];
            long[] rawMins = new long[stripes.size()];
            long[] rawMaxs = new long[stripes.size()];
            BytesRef[] rawMinBytes = bytesRef ? new BytesRef[stripes.size()] : null;
            BytesRef[] rawMaxBytes = bytesRef ? new BytesRef[stripes.size()] : null;
            long row = 0L;
            int columnId = sortType.getId();
            for (int i = 0; i < stripes.size(); i++) {
                StripeInformation stripe = stripes.get(i);
                startRows[i] = row;
                row += stripe.getNumberOfRows();
                active[i] = stripe.getOffset() >= rangeStart && stripe.getOffset() < rangeEnd;
                if (active[i] && i < stripeStats.size()) {
                    ColumnStatistics[] columnStatistics = stripeStats.get(i).getColumnStatistics();
                    if (columnId < columnStatistics.length) {
                        ColumnStatistics stats = columnStatistics[columnId];
                        if (stats == null) {
                            continue;
                        }
                        long nulls = stripe.getNumberOfRows() - stats.getNumberOfValues();
                        if (bytesRef) {
                            BytesRef min = rawMinBytes(stats, sortType);
                            BytesRef max = rawMaxBytes(stats, sortType);
                            if (min != null && max != null) {
                                hasStats[i] = true;
                                nullCounts[i] = nulls;
                                rawMinBytes[i] = min;
                                rawMaxBytes[i] = max;
                            } else if (stats.getNumberOfValues() == 0 && nulls > 0) {
                                hasStats[i] = true;
                                nullOnly[i] = true;
                                nullCounts[i] = nulls;
                            }
                        } else {
                            Long min = rawMin(stats, sortType, threshold.elementType());
                            Long max = rawMax(stats, sortType, threshold.elementType());
                            if (min != null && max != null) {
                                hasStats[i] = true;
                                nullCounts[i] = nulls;
                                rawMins[i] = min;
                                rawMaxs[i] = max;
                            } else if (stats.getNumberOfValues() == 0 && nulls > 0) {
                                hasStats[i] = true;
                                nullOnly[i] = true;
                                nullCounts[i] = nulls;
                            }
                        }
                    }
                }
            }
            startRows[stripes.size()] = row;
            return new StripeSkipTable(
                threshold,
                startRows,
                active,
                hasStats,
                nullOnly,
                nullCounts,
                rawMins,
                rawMaxs,
                rawMinBytes,
                rawMaxBytes
            );
        }

        boolean noFurtherCandidates() {
            return threshold.noFurtherCandidates();
        }

        int stripeIndexForRow(long rowNumber) {
            int low = 0;
            int high = active.length - 1;
            while (low <= high) {
                int mid = (low + high) >>> 1;
                if (rowNumber < startRows[mid]) {
                    high = mid - 1;
                } else if (rowNumber >= startRows[mid + 1]) {
                    low = mid + 1;
                } else {
                    return mid;
                }
            }
            return -1;
        }

        boolean dominated(int stripeIndex) {
            if (stripeIndex < 0 || stripeIndex >= active.length || active[stripeIndex] == false || hasStats[stripeIndex] == false) {
                return false;
            }
            if (nullOnly[stripeIndex]) {
                return threshold.dominatesNulls(nullCounts[stripeIndex]);
            }
            if (rawMinBytes != null) {
                return threshold.dominates(rawMinBytes[stripeIndex], rawMaxBytes[stripeIndex], nullCounts[stripeIndex]);
            }
            return threshold.dominates(rawMins[stripeIndex], rawMaxs[stripeIndex], nullCounts[stripeIndex]);
        }

        int nextNonDominatedStripe(int fromStripe) {
            for (int i = fromStripe; i < active.length; i++) {
                if (active[i] && dominated(i) == false) {
                    return i;
                }
            }
            return -1;
        }

        long stripeStartRow(int stripeIndex) {
            return startRows[stripeIndex];
        }

        private static Long rawMin(ColumnStatistics stats, TypeDescription sortType, ElementType elementType) {
            return switch (elementType) {
                case LONG -> sortType.getCategory() == TypeDescription.Category.LONG && stats instanceof IntegerColumnStatistics intStats
                    ? intStats.getMinimum()
                    : null;
                case INT -> sortType.getCategory() == TypeDescription.Category.INT && stats instanceof IntegerColumnStatistics intStats
                    ? intStats.getMinimum()
                    : null;
                case DOUBLE -> stats instanceof DoubleColumnStatistics doubleStats ? rawDouble(doubleStats.getMinimum()) : null;
                case BOOLEAN -> stats instanceof BooleanColumnStatistics booleanStats ? (booleanStats.getFalseCount() > 0 ? 0L : 1L) : null;
                default -> null;
            };
        }

        private static Long rawMax(ColumnStatistics stats, TypeDescription sortType, ElementType elementType) {
            return switch (elementType) {
                case LONG -> sortType.getCategory() == TypeDescription.Category.LONG && stats instanceof IntegerColumnStatistics intStats
                    ? intStats.getMaximum()
                    : null;
                case INT -> sortType.getCategory() == TypeDescription.Category.INT && stats instanceof IntegerColumnStatistics intStats
                    ? intStats.getMaximum()
                    : null;
                case DOUBLE -> stats instanceof DoubleColumnStatistics doubleStats ? rawDouble(doubleStats.getMaximum()) : null;
                case BOOLEAN -> stats instanceof BooleanColumnStatistics booleanStats ? (booleanStats.getTrueCount() > 0 ? 1L : 0L) : null;
                default -> null;
            };
        }

        private static Long rawDouble(double value) {
            return Double.isNaN(value) ? null : NumericUtils.doubleToSortableLong(value);
        }

        /**
         * Lexicographic min/max for a {@code BYTES_REF} threshold. Only string-family columns carry a
         * comparable byte range; {@link StringColumnStatistics} min/max use UTF-8 (Text) ordering,
         * which matches {@link BytesRef#compareTo}. Truncated stats stay safe because ORC reports a
         * lower bound for the minimum and an upper bound for the maximum, so the true value range is
         * always contained within {@code [min, max]} and we never skip a stripe that could contribute.
         * Returns {@code null} for any other column type so a coerced (non-string) column is never
         * skipped.
         */
        private static BytesRef rawMinBytes(ColumnStatistics stats, TypeDescription sortType) {
            if (isStringFamily(sortType) && stats instanceof StringColumnStatistics strStats && strStats.getMinimum() != null) {
                return new BytesRef(strStats.getMinimum());
            }
            return null;
        }

        private static BytesRef rawMaxBytes(ColumnStatistics stats, TypeDescription sortType) {
            if (isStringFamily(sortType) && stats instanceof StringColumnStatistics strStats && strStats.getMaximum() != null) {
                return new BytesRef(strStats.getMaximum());
            }
            return null;
        }

        private static boolean isStringFamily(TypeDescription sortType) {
            return switch (sortType.getCategory()) {
                case STRING, VARCHAR, CHAR -> true;
                default -> false;
            };
        }
    }

    static RuntimeException wrapBatchIoException(IOException e) {
        RuntimeException classified = ExternalFailures.classify(e);
        if (classified.getClass() == ExternalClientException.class && ExceptionsHelper.unwrap(e, ExternalException.class) == null) {
            return new IllegalArgumentException("Failed to read ORC batch", e);
        }
        return classified;
    }

    private static class OrcPageIterator implements CloseableIterator<Page> {
        private final Reader reader;
        private final RecordReader rows;
        private final List<DatasetField> attributes;
        private final BlockFactory blockFactory;
        private final VectorizedRowBatch batch;
        private final StripeSkipTable stripeSkipTable;
        private boolean exhausted = false;
        private boolean batchReady = false;
        /**
         * For each projected attribute, the path of child indices from the root struct down to
         * the leaf column. Top-level fields have length-1 paths; nested struct subfields have
         * longer paths that walk through {@link StructColumnVector#fields}.
         * Attributes absent from the file map to {@code null}.
         */
        private final Map<String, int[]> fieldNameToPath;
        /**
         * Per-projected-attribute leaf {@link TypeDescription} in the FILE's schema ({@code null} for columns absent
         * from the file and for the synthetic {@code _rowPosition}). Carries the physical side of a declared-type
         * coercion: the block conversion needs it to tell an ORC {@code DATE} (days since epoch, LongColumnVector)
         * apart from a {@code bigint} declared {@code datetime} (raw epoch millis, also LongColumnVector).
         */
        private final TypeDescription[] leafTypes;
        /**
         * Per-projected-attribute declared date parse pattern ({@code null} when none declared), resolved once from
         * the reader's {@code declaredDateFormats}. Consumed only by the string&rarr;datetime coerced conversion.
         */
        private final DateFormatter[] declaredFormatters;
        /** Index of the synthetic {@code _rowPosition} attribute, or {@code -1} when not projected. */
        private final int rowPositionColumnIndex;
        /** File location for warning/error messages. */
        private final String fileLocation;
        /** See {@link #coercionWarnings()}. */
        private SkipWarnings coercionWarnings;
        /**
         * Relay for this read's per-value coercion warnings, or {@code null} to fall back to emitting
         * directly via {@code HeaderWarning}. Under the async source this iterator runs on a background
         * reader thread, so a non-null sink (the source buffer relay) is required for the warnings to
         * reach the response; see {@link #coercionWarnings()}. Mirrors {@code ParquetFormatReader}.
         */
        @Nullable
        private final Consumer<String> warningSink;
        /** The read's error policy; strict ({@code fail_fast}) makes {@link #coercionWarnings()} return {@code null}. */
        private final ErrorPolicy errorPolicy;
        /**
         * Per-batch row-drop accumulator for {@code skip_row} mode; {@code null} for other modes.
         * {@link ColumnarRowDropHelper#beginBatch} is called at the start of each ORC batch in
         * {@link #convertToPage()}.
         */
        @Nullable
        private final ColumnarRowDropHelper rowDropHelper;
        /**
         * Deferred absent-column warning state: non-null when at least one projected attribute has
         * {@link DataType#NULL} (the {@link #resolveProjection} sentinel for columns absent from
         * the ORC file's schema). Emitted lazily in {@link #next()} after the first batch is
         * confirmed loaded, so that stripes pruned to zero rows by the skip table never trigger
         * warnings for a column that never affected the result.
         */
        @Nullable
        private String[] pendingAbsentWarnings;
        @Nullable
        private Consumer<String> pendingAbsentWarnSink;
        /**
         * File-global row number of the first row in the current batch, captured from
         * {@link RecordReader#getRowNumber()} immediately before each {@code nextBatch}. ORC reports
         * an absolute, file-global row number even on stripe-ranged reads, so it is split-invariant.
         */
        private long batchStartRow;

        @Nullable
        private final OrcReaderCounters counters;
        /** Breaker bytes charged for {@link #batch}, released on close. */
        private long rowBatchBytes;

        OrcPageIterator(
            Reader reader,
            RecordReader rows,
            TypeDescription schema,
            List<DatasetField> attributes,
            int batchSize,
            long rowBatchBytes,
            BlockFactory blockFactory,
            StripeSkipTable stripeSkipTable,
            OrcReaderCounters counters,
            Map<String, String> declaredDateFormats,
            Set<String> declaredTypeColumns,
            String fileLocation,
            ErrorPolicy errorPolicy,
            @Nullable Consumer<String> warningSink,
            @Nullable SharedErrorBudget sharedErrorBudget,
            long rangeStart,
            long rangeEnd
        ) {
            this.errorPolicy = errorPolicy;
            this.warningSink = warningSink;
            this.rowDropHelper = sharedErrorBudget != null
                ? ColumnarRowDropHelper.forSharedBudgetOwner(sharedErrorBudget)
                : ColumnarRowDropHelper.forPolicy(errorPolicy, fileLocation);
            this.reader = reader;
            this.rows = rows;
            this.attributes = attributes;
            this.blockFactory = blockFactory;
            this.rowBatchBytes = rowBatchBytes;
            this.batch = schema.createRowBatch(batchSize);
            this.stripeSkipTable = stripeSkipTable;
            this.counters = counters;

            this.rowPositionColumnIndex = SyntheticColumns.rowPositionIndexInAttributes(attributes);
            this.fileLocation = fileLocation;

            this.fieldNameToPath = new HashMap<>(attributes.size());
            this.leafTypes = new TypeDescription[attributes.size()];
            this.declaredFormatters = new DateFormatter[attributes.size()];
            // Top-level field index, computed once for literal-name lookups.
            Map<String, Integer> topLevelToIndex = new HashMap<>();
            List<String> topLevelNames = schema.getFieldNames();
            for (int i = 0; i < topLevelNames.size(); i++) {
                topLevelToIndex.put(topLevelNames.get(i), i);
            }
            for (int col = 0; col < attributes.size(); col++) {
                DatasetField attr = attributes.get(col);
                String name = attr.name();
                int[] path = fieldNameToPath.get(name);
                if (path == null) {
                    Integer topLevelIdx = topLevelToIndex.get(name);
                    path = topLevelIdx != null ? new int[] { topLevelIdx } : resolveDottedPath(schema, name);
                    if (path != null) {
                        fieldNameToPath.put(name, path);
                    }
                }
                if (path != null) {
                    leafTypes[col] = leafTypeForPath(schema, path);
                }
                String pattern = declaredDateFormats.get(name);
                if (pattern != null) {
                    declaredFormatters[col] = DateFormatter.forPattern(pattern);
                }
            }
            String dropReason = validatePlannerTypesAgainstFile(fileLocation, declaredTypeColumns);
            if (dropReason != null) {
                // Charged once, here, so no stripe of this file is decoded only to be dropped.
                ColumnarRowDropHelper.dropWholeRead(
                    sharedErrorBudget,
                    errorPolicy,
                    fileLocation,
                    rowsInRange(reader, rangeStart, rangeEnd),
                    dropReason
                );
                exhausted = true;
            }

            // Collect columns absent from the ORC file. resolveProjection uses DataType.NULL as a
            // sentinel for columns not found in the file schema; those columns are null-filled
            // silently in convertToPage(). Defer warning to the first batch so stripes pruned to
            // zero rows by the skip table do not trigger spurious absent-column warnings.
            if (warningSink != null) {
                List<String> absent = null;
                for (int col = 0; col < attributes.size(); col++) {
                    if (col == rowPositionColumnIndex) {
                        continue;
                    }
                    // DataType.NULL is resolveProjection's sentinel for "column absent from ORC file"
                    // (convertOrcSchemaToAttributes never produces DataType.NULL from real ORC types).
                    // Note: unlike Parquet's buildAbsentColumnWarnings, we cannot filter out columns
                    // whose declared type was DataType.UNSUPPORTED because resolveProjection replaces
                    // the original declared type with DataType.NULL for absent columns — the original
                    // type is no longer available here. In practice, UNSUPPORTED-declared columns are
                    // not projected into the ORC reader, so this edge case is not expected to surface.
                    if (attributes.get(col).dataType() == DataType.NULL) {
                        if (absent == null) {
                            absent = new ArrayList<>();
                        }
                        absent.add(attributes.get(col).name());
                    }
                }
                if (absent != null) {
                    this.pendingAbsentWarnings = absent.toArray(String[]::new);
                    this.pendingAbsentWarnSink = warningSink;
                }
            }
        }

        /** Walks {@code path} down the file schema's STRUCT children to the leaf {@link TypeDescription}. */
        private static TypeDescription leafTypeForPath(TypeDescription schema, int[] path) {
            TypeDescription current = schema;
            for (int idx : path) {
                current = current.getChildren().get(idx);
            }
            return current;
        }

        /**
         * The per-file manifestation of the declared-coercion castability check ({@code DeclaredTypeCoercions}): a
         * projected attribute whose planner type can be satisfied from this file's ORC-derived type — same type, a
         * {@link EsqlDataTypeConverter#commonType} widening, or a supported coercion — decodes; anything else emits a
         * response Warning header (and a log warning) and reads as null instead of decoding garbage or failing with a
         * vector class cast. Mirrors the Parquet reader's {@code validatePlannerTypesAgainstFile}: the resolver has
         * already fail-fasted against the anchor footer, but a multi-file glob can drift from the anchor.
         * <p>
         * The {@code DeclaredTypeCoercions#supports} escape — which admits lossy narrowing — is honored only for a column
         * in {@code declaredTypeColumns} (target type from an explicit declaration, so a per-value coerce is licensed).
         * For an INFERRED target the escape does not apply: a cross-file clash must widen-or-null, never downcast.
         * <p>
         * A declared column that is neither follows the read's error policy
         * ({@link DeclaredTypeCoercions#onUncoercibleColumn}): {@code fail_fast} fails the read, {@code null_field} nulls
         * the column as above, and {@code skip_row} drops every row of the file, which the caller does when this returns
         * non-{@code null}.
         *
         * @return under {@code skip_row}, why every row of the file must be dropped; otherwise {@code null}
         */
        @Nullable
        private String validatePlannerTypesAgainstFile(String fileLocation, Set<String> declaredTypeColumns) {
            // Reported once the loop is done, and only if no declared column drops the file's rows: a column of rows
            // that never reach the page does not read null.
            List<String> nullDetails = null;
            SkipWarnings dropWarnings = null;
            String dropReason = null;
            for (int col = 0; col < attributes.size(); col++) {
                DatasetField attr = attributes.get(col);
                TypeDescription leafType = leafTypes[col];
                if (leafType == null || col == rowPositionColumnIndex) {
                    continue;
                }
                DataType planner = attr.dataType();
                if (planner == DataType.NULL || planner == DataType.UNSUPPORTED) {
                    continue;
                }
                DataType actualInFile = convertOrcTypeToEsql(leafType);
                DataType widened = EsqlDataTypeConverter.commonType(planner, actualInFile);
                boolean declared = declaredTypeColumns.contains(attr.name());
                boolean compatible = planner == actualInFile || (widened != null && widened == planner)
                // Lossy-narrowing coercion escape is reserved for DECLARED columns; an inferred target may only widen.
                    || (declared && DeclaredTypeCoercions.supports(actualInFile, planner));
                if (compatible == false) {
                    String outcome = "returning null";
                    if (declared && errorPolicy.isStrict()) {
                        DeclaredTypeCoercions.onUncoercibleColumn(attr.name(), fileLocation, actualInFile, planner, null);
                    } else if (declared && errorPolicy.mode() == ErrorPolicy.Mode.SKIP_ROW) {
                        if (dropWarnings == null) {
                            dropWarnings = new SkipWarnings(DeclaredTypeCoercions.uncoercibleColumnsDropSummary(fileLocation), warningSink);
                        }
                        DeclaredTypeCoercions.onUncoercibleColumn(attr.name(), fileLocation, actualInFile, planner, dropWarnings);
                        if (dropReason == null) {
                            dropReason = DeclaredTypeCoercions.uncoercibleColumnDetail(attr.name(), actualInFile, planner);
                        }
                        outcome = "skipping the file's rows";
                    } else {
                        if (nullDetails == null) {
                            nullDetails = new ArrayList<>();
                        }
                        nullDetails.add(DeclaredTypeCoercions.uncoercibleColumnDetail(attr.name(), actualInFile, planner));
                    }
                    LOGGER.warn(
                        "Column [{}] in [{}] is [{}] in the file, [{}] in the query; {}",
                        attr.name(),
                        fileLocation,
                        actualInFile.typeName(),
                        planner.typeName(),
                        outcome
                    );
                    fieldNameToPath.remove(attr.name());
                    leafTypes[col] = null;
                }
            }
            if (nullDetails != null && dropReason == null) {
                SkipWarnings nullWarnings = new SkipWarnings(
                    DeclaredTypeCoercions.uncoercibleColumnsNullSummary(fileLocation),
                    warningSink
                );
                nullDetails.forEach(nullWarnings::add);
            }
            return dropReason;
        }

        /** The rows of the stripes that start in {@code [rangeStart, rangeEnd)}: the stripes this read covers. */
        private static long rowsInRange(Reader reader, long rangeStart, long rangeEnd) {
            long rows = 0;
            for (StripeInformation stripe : reader.getStripes()) {
                long off = stripe.getOffset();
                if (off >= rangeStart && off < rangeEnd) {
                    rows += stripe.getNumberOfRows();
                }
            }
            return rows;
        }

        /**
         * Resolves a dotted attribute name to a root-to-leaf child-index path. Returns
         * {@code null} when the name has no match. Stops at the first non-STRUCT segment, so
         * dotted paths into LIST/MAP children are not resolved (matches the schema flattening).
         */
        private static int[] resolveDottedPath(TypeDescription schema, String dottedName) {
            String[] segments = dottedName.split("\\.");
            int[] tentative = new int[segments.length];
            TypeDescription current = schema;
            for (int i = 0; i < segments.length; i++) {
                if (current.getCategory() != TypeDescription.Category.STRUCT) {
                    return null;
                }
                List<String> names = current.getFieldNames();
                int idx = names.indexOf(segments[i]);
                if (idx < 0) {
                    return null;
                }
                tentative[i] = idx;
                current = current.getChildren().get(idx);
            }
            return tentative;
        }

        private void emitAbsentColumnWarningsOnce() {
            Consumer<String> sink = pendingAbsentWarnSink;
            if (sink == null) {
                return;
            }
            pendingAbsentWarnSink = null;
            String[] names = pendingAbsentWarnings;
            pendingAbsentWarnings = null;
            for (String name : names) {
                sink.accept(SkipWarnings.absentColumnMessage(name));
            }
        }

        @Override
        public boolean hasNext() {
            if (exhausted) {
                return false;
            }
            if (batchReady) {
                return true;
            }
            try {
                while (true) {
                    if (stripeSkipTable != null && stripeSkipTable.noFurtherCandidates()) {
                        exhausted = true;
                        return false;
                    }
                    if (skipDominatedStripes()) {
                        if (exhausted) {
                            return false;
                        }
                        continue;
                    }
                    // Capture the absolute file-global row number BEFORE reading the batch: after
                    // nextBatch advances the cursor, getRowNumber() points past the batch.
                    long startRow = rows.getRowNumber();
                    if (rows.nextBatch(batch)) {
                        batchStartRow = startRow;
                        batchReady = true;
                        return true;
                    } else {
                        exhausted = true;
                        return false;
                    }
                }
            } catch (IOException e) {
                throw wrapBatchIoException(e);
            }
        }

        private boolean skipDominatedStripes() throws IOException {
            if (stripeSkipTable == null) {
                return false;
            }
            int stripeIndex = stripeSkipTable.stripeIndexForRow(rows.getRowNumber());
            if (stripeSkipTable.dominated(stripeIndex) == false) {
                return false;
            }
            int nextStripe = stripeSkipTable.nextNonDominatedStripe(stripeIndex + 1);
            if (nextStripe < 0) {
                exhausted = true;
                return true;
            }
            rows.seekToRow(stripeSkipTable.stripeStartRow(nextStripe));
            return true;
        }

        @Override
        public Page next() {
            if (hasNext() == false) {
                throw new NoSuchElementException();
            }
            batchReady = false;
            // Build the page first: if convertToPage() throws (e.g. corrupt data), no data
            // was produced so the absent-column warning would be misleading. Emit only after
            // the page is fully built — mirrors ParquetColumnIterator's contract.
            Page page = convertToPage();
            if (rowDropHelper != null) {
                rowDropHelper.addToTotals(batch.size, rowDropHelper.failedCount());
                try {
                    rowDropHelper.checkBudget();
                } catch (Exception e) {
                    page.releaseBlocks();
                    throw e;
                }
            }
            if (counters != null) {
                counters.addRowsEmitted(page.getPositionCount());
            }
            emitAbsentColumnWarningsOnce();
            return page;
        }

        private Page convertToPage() {
            int rowCount = batch.size;
            if (rowDropHelper != null) {
                rowDropHelper.beginBatch(rowCount);
            }
            IntConsumer failedSink = rowDropHelper != null ? rowDropHelper::markFailed : null;
            Block[] blocks = new Block[attributes.size()];

            for (int col = 0; col < attributes.size(); col++) {
                DatasetField attribute = attributes.get(col);
                String fieldName = attribute.name();
                DataType dataType = attribute.dataType();

                try {
                    if (col == rowPositionColumnIndex) {
                        blocks[col] = buildRowPositionBlock(rowCount);
                        continue;
                    }
                    int[] path = fieldNameToPath.get(fieldName);
                    if (path == null) {
                        blocks[col] = blockFactory.newConstantNullBlock(rowCount);
                        continue;
                    }
                    ColumnVector vector = batch.cols[path[0]];
                    // Collect ancestor struct nulls so that a null parent forces a null child
                    // regardless of the child vector's own per-row state. ORC populates child
                    // vector slots independently of parent nulls (Risk 1 in the implementation
                    // plan); without OR'ing the ancestor null bits, we can leak stale child
                    // values for rows where the parent struct was null.
                    BitSet ancestorNulls = null;
                    for (int i = 1; i < path.length; i++) {
                        StructColumnVector sv = (StructColumnVector) vector;
                        if (sv.noNulls == false) {
                            if (sv.isRepeating) {
                                if (sv.isNull[0]) {
                                    // Whole batch is null at this ancestor.
                                    blocks[col] = blockFactory.newConstantNullBlock(rowCount);
                                    ancestorNulls = null;
                                    vector = null;
                                    break;
                                }
                            } else {
                                // Reuse the shared boolean[]->BitSet helper plus BitSet.or so each
                                // ancestor contributes via a single bulk operation rather than a
                                // hand-rolled per-row loop; matches the pattern used elsewhere in
                                // the reader for converting ORC's raw null arrays.
                                BitSet svNulls = ColumnBlockConversions.toBitSet(sv.isNull, rowCount);
                                if (ancestorNulls == null) {
                                    ancestorNulls = svNulls;
                                } else if (svNulls != null) {
                                    ancestorNulls.or(svNulls);
                                }
                            }
                        }
                        vector = sv.fields[path[i]];
                    }
                    if (vector == null) {
                        continue;
                    }
                    blocks[col] = createBlock(
                        vector,
                        dataType,
                        rowCount,
                        ancestorNulls,
                        leafTypes[col],
                        declaredFormatters[col],
                        fieldName,
                        failedSink
                    );
                } catch (Exception e) {
                    Releasables.closeExpectNoException(blocks);
                    throw e;
                }
            }

            // Every slot is populated by the loop above (the ancestor-null shortcut fills its slot before
            // nulling `vector`), so filterBlocks has no null slots to skip and none are left to backfill —
            // unlike the Parquet iterators, which leave absent columns null until after the compaction.
            if (rowDropHelper != null && rowDropHelper.hasFailures()) {
                blocks = rowDropHelper.filterBlocks(blocks, blockFactory);
            }
            return new Page(blocks);
        }

        /**
         * Emits the synthetic {@code _rowPosition} column: the file-global row index of each row in
         * the batch, {@code [batchStartRow, batchStartRow + rowCount)}. Never null. This is the
         * opaque, split-invariant per-record token the producer pipeline renders as
         * {@code _file.record_ref}.
         *
         * <p>Direct array fill + {@link BlockFactory#newLongArrayVector} rather than
         * {@link LongVector.Builder#appendLong}: the values are a known-size arithmetic sequence,
         * so we skip the builder's per-element method-call overhead and finalization copy. The
         * tight primitive loop is SIMD-vectorizable; circuit-breaker accounting is preserved by
         * {@code newLongArrayVector}.
         */
        private Block buildRowPositionBlock(int rowCount) {
            long[] values = new long[rowCount];
            long base = batchStartRow;
            for (int i = 0; i < rowCount; i++) {
                values[i] = base + i;
            }
            return blockFactory.newLongArrayVector(values, rowCount).asBlock();
        }

        /**
         * Builds a block from {@code vector}, OR'ing in {@code ancestorNulls} (the per-row null
         * mask synthesized from any STRUCT ancestors on the path to this leaf). Pass {@code null}
         * for top-level columns. For nested leaves, this is the only place ancestor null
         * propagation happens — ORC populates child vector slots independently of parent struct
         * nulls, so callers must compose the two before block construction.
         *
         * <p>When the leaf vector has {@code isRepeating == true} (all values identical) and
         * {@code ancestorNulls} carries per-row variation, the repeating optimization in
         * {@link ColumnBlockConversions} (which only inspects position 0) would erase that
         * per-row signal. In this case we both materialize {@code leafNulls} per-row and force
         * the downstream conversion to iterate position-by-position by passing
         * {@code effectiveRepeating == false}. Because the helpers iterate
         * {@code values[0..rowCount-1]} in their non-repeating branch, we also broadcast the
         * underlying value array via {@link #longValuesFor}/{@link #doubleValuesFor} (and the
         * inline {@code readFromZero} pattern in the bytes/decimal/datetime paths) so positions
         * {@code >0} read the only meaningful slot ({@code 0}) rather than stale data.
         */
        private Block createBlock(
            ColumnVector vector,
            DataType dataType,
            int rowCount,
            BitSet ancestorNulls,
            TypeDescription leafType,
            DateFormatter dateFormatter,
            String columnName,
            @Nullable IntConsumer failedPositionSink
        ) {
            // Declared-type coercion beyond the fused pairs: decode the column (or LIST element)
            // at the file's own type with the arms below, then coerce the block to the declared
            // type. Per-value failures follow the read's error policy: the default nulls the cell
            // + emits a response Warning, fail_fast fails the read (null sink from
            // coercionWarnings()). Mirrors the Parquet readers so the two columnar formats cannot
            // drift.
            DataType fileType = leafType != null ? convertOrcTypeToEsql(leafType) : null;
            if (DeclaredTypeCoercions.needsBlockCast(fileType, dataType, dateFormatter != null)) {
                Block physical = createBlockAs(vector, fileType, rowCount, ancestorNulls, leafType, dateFormatter, columnName, null);
                try {
                    return DeclaredTypeCoercions.castBlock(
                        physical,
                        fileType,
                        dataType,
                        dateFormatter,
                        blockFactory,
                        columnName,
                        coercionWarnings(),
                        failedPositionSink
                    );
                } finally {
                    physical.close();
                }
            }
            return createBlockAs(vector, dataType, rowCount, ancestorNulls, leafType, dateFormatter, columnName, failedPositionSink);
        }

        /**
         * The coercion-failure sink for this read, or {@code null} under {@code fail_fast} — the
         * strict contract of {@code DeclaredTypeCoercions}, where a {@code null} sink means the
         * failure propagates and the read fails instead of warn+null.
         */
        @Nullable
        private SkipWarnings coercionWarnings() {
            if (errorPolicy.isStrict()) {
                return null;
            }
            if (coercionWarnings == null) {
                String outcome = errorPolicy.mode() == ErrorPolicy.Mode.SKIP_ROW ? "skipping their rows" : "returning null";
                String prefix = "Some values in [" + fileLocation + "] cannot be read as their declared type; ";
                coercionWarnings = new SkipWarnings(prefix + outcome, prefix + SkipWarnings.REMOVED_FROM_MULTI_VALUE_OUTCOME, warningSink);
            }
            return coercionWarnings;
        }

        /** The physical decode arms; {@code dataType} is the type the block is decoded AS (see {@link #createBlock}). */
        private Block createBlockAs(
            ColumnVector vector,
            DataType dataType,
            int rowCount,
            BitSet ancestorNulls,
            TypeDescription leafType,
            DateFormatter dateFormatter,
            String columnName,
            @Nullable IntConsumer failedPositionSink
        ) {
            if (vector instanceof ListColumnVector listCol) {
                // LIST<primitive> is unreachable below a STRUCT ancestor today (LIST<STRUCT> is
                // intentionally unsupported); fall back to the existing path which does not
                // consume ancestorNulls. If/when nested LIST<primitive> projection is added the
                // listCol path needs the same OR.
                // The element's file type drives the LIST<datetime> decode the same way leafType drives the flat one.
                TypeDescription elementType = leafType != null
                    && leafType.getChildren() != null
                    && leafType.getChildren().isEmpty() == false ? leafType.getChildren().get(0) : null;
                return createListBlock(listCol, dataType, rowCount, elementType, dateFormatter, columnName, failedPositionSink);
            }
            boolean ancestorContributes = ancestorNulls != null && ancestorNulls.isEmpty() == false;
            boolean effectiveNoNulls = vector.noNulls && ancestorContributes == false;
            BitSet leafNulls = leafNullsFor(vector, rowCount);
            if (ancestorNulls != null) {
                leafNulls.or(ancestorNulls);
            }
            // A repeating leaf below per-row ancestor nulls must be expanded: the conversion
            // helpers treat isRepeating as "constant block from position 0" which would drop
            // ancestor-null variation at positions >0. We also need to materialize the value
            // array because the helpers iterate values[0..rowCount-1] in their non-repeating
            // branch, and ORC only guarantees values[0] is meaningful when isRepeating==true.
            boolean expandRepeating = vector.isRepeating && ancestorContributes;
            boolean effectiveRepeating = vector.isRepeating && ancestorContributes == false;
            return switch (dataType) {
                case BOOLEAN -> ColumnBlockConversions.booleanColumnFromLongs(
                    blockFactory,
                    longValuesFor((LongColumnVector) vector, rowCount, expandRepeating),
                    rowCount,
                    effectiveNoNulls,
                    effectiveRepeating,
                    leafNulls
                );
                case INTEGER -> ColumnBlockConversions.intColumnFromLongs(
                    blockFactory,
                    longValuesFor((LongColumnVector) vector, rowCount, expandRepeating),
                    rowCount,
                    effectiveNoNulls,
                    effectiveRepeating,
                    leafNulls
                );
                case LONG -> ColumnBlockConversions.longColumn(
                    blockFactory,
                    longValuesFor((LongColumnVector) vector, rowCount, expandRepeating),
                    rowCount,
                    effectiveNoNulls,
                    effectiveRepeating,
                    leafNulls,
                    true
                );
                case DOUBLE -> createDoubleBlock(vector, rowCount, effectiveNoNulls, leafNulls, effectiveRepeating, expandRepeating);
                case KEYWORD, TEXT -> createBytesRefBlock(vector, rowCount, effectiveNoNulls, leafNulls, effectiveRepeating);
                case DATETIME -> createDatetimeBlock(
                    vector,
                    rowCount,
                    effectiveNoNulls,
                    leafNulls,
                    effectiveRepeating,
                    leafType,
                    dateFormatter,
                    columnName,
                    failedPositionSink
                );
                default -> blockFactory.newConstantNullBlock(rowCount);
            };
        }

        /**
         * Returns the long-valued backing array for {@code vector}, broadcasting position 0 to a
         * fresh per-row array when {@code expandRepeating} is true. ORC's repeating contract
         * only populates index 0, so iterating positions {@code >0} on the original array
         * would read stale data.
         */
        private static long[] longValuesFor(LongColumnVector vector, int rowCount, boolean expandRepeating) {
            if (expandRepeating == false) {
                return vector.vector;
            }
            long[] expanded = new long[rowCount];
            long v0 = vector.vector[0];
            for (int i = 0; i < rowCount; i++) {
                expanded[i] = v0;
            }
            return expanded;
        }

        private static double[] doubleValuesFor(DoubleColumnVector vector, int rowCount, boolean expandRepeating) {
            if (expandRepeating == false) {
                return vector.vector;
            }
            double[] expanded = new double[rowCount];
            double v0 = vector.vector[0];
            for (int i = 0; i < rowCount; i++) {
                expanded[i] = v0;
            }
            return expanded;
        }

        /**
         * Builds a per-row null bitset for {@code vector}. When the vector is repeating with
         * nulls, ORC only guarantees {@code isNull[0]} is meaningful — positions {@code >0} may
         * be stale, so broadcast position 0 to all rows rather than reading the array.
         */
        private static BitSet leafNullsFor(ColumnVector vector, int rowCount) {
            if (vector.noNulls) {
                return new BitSet(rowCount);
            }
            if (vector.isRepeating) {
                BitSet bits = new BitSet(rowCount);
                if (vector.isNull[0]) {
                    bits.set(0, rowCount);
                }
                return bits;
            }
            return ColumnBlockConversions.toBitSet(vector.isNull, rowCount);
        }

        private Block createListBlock(
            ListColumnVector listCol,
            DataType elementType,
            int rowCount,
            TypeDescription elementFileType,
            DateFormatter dateFormatter,
            String columnName,
            @Nullable IntConsumer failedPositionSink
        ) {
            return switch (elementType) {
                case KEYWORD, TEXT -> createListBytesRefBlock(listCol, rowCount);
                case INTEGER -> createListIntBlock(listCol, rowCount);
                case LONG -> createListLongBlock(listCol, rowCount);
                case DOUBLE -> createListDoubleBlock(listCol, rowCount);
                case BOOLEAN -> createListBooleanBlock(listCol, rowCount);
                case DATETIME -> createListDatetimeBlock(listCol, rowCount, elementFileType, dateFormatter, columnName, failedPositionSink);
                default -> blockFactory.newConstantNullBlock(rowCount);
            };
        }

        /**
         * Number of non-null child elements in {@code [start, start+len)}. A null child element is
         * skipped rather than emitted (as a zero) — matching the Parquet list decode
         * ({@code ParquetColumnDecoding.readListRow} appends only defined elements) and ORC's own
         * {@code createListDatetimeBlock}. Callers treat a zero count (empty list or all-null
         * elements) as a null position.
         */
        private static int countNonNullElements(ColumnVector child, int start, int len) {
            if (child.noNulls) {
                return len;
            }
            int count = 0;
            for (int j = 0; j < len; j++) {
                if (child.isNull[start + j] == false) {
                    count++;
                }
            }
            return count;
        }

        private Block createListBytesRefBlock(ListColumnVector listCol, int rowCount) {
            BytesColumnVector child = (BytesColumnVector) listCol.child;
            try (var builder = blockFactory.newBytesRefBlockBuilder(rowCount)) {
                for (int i = 0; i < rowCount; i++) {
                    if (listCol.noNulls == false && listCol.isNull[i]) {
                        builder.appendNull();
                        continue;
                    }
                    int start = (int) listCol.offsets[i];
                    int len = (int) listCol.lengths[i];
                    if (countNonNullElements(child, start, len) == 0) {
                        builder.appendNull();
                        continue;
                    }
                    builder.beginPositionEntry();
                    for (int j = 0; j < len; j++) {
                        int idx = start + j;
                        if (child.noNulls == false && child.isNull[idx]) {
                            continue; // null element: skip, like the Parquet list decode
                        }
                        builder.appendBytesRef(
                            Utf8Sanitizer.sanitize(
                                new org.apache.lucene.util.BytesRef(child.vector[idx], child.start[idx], child.length[idx])
                            )
                        );
                    }
                    builder.endPositionEntry();
                }
                return builder.build();
            }
        }

        private Block createListIntBlock(ListColumnVector listCol, int rowCount) {
            LongColumnVector child = (LongColumnVector) listCol.child;
            try (var builder = blockFactory.newIntBlockBuilder(rowCount)) {
                for (int i = 0; i < rowCount; i++) {
                    if (listCol.noNulls == false && listCol.isNull[i]) {
                        builder.appendNull();
                        continue;
                    }
                    int start = (int) listCol.offsets[i];
                    int len = (int) listCol.lengths[i];
                    if (countNonNullElements(child, start, len) == 0) {
                        builder.appendNull();
                        continue;
                    }
                    builder.beginPositionEntry();
                    for (int j = 0; j < len; j++) {
                        int idx = start + j;
                        if (child.noNulls == false && child.isNull[idx]) {
                            continue; // null element: skip, like the Parquet list decode
                        }
                        builder.appendInt((int) child.vector[idx]);
                    }
                    builder.endPositionEntry();
                }
                return builder.build();
            }
        }

        private Block createListLongBlock(ListColumnVector listCol, int rowCount) {
            LongColumnVector child = (LongColumnVector) listCol.child;
            try (var builder = blockFactory.newLongBlockBuilder(rowCount)) {
                for (int i = 0; i < rowCount; i++) {
                    if (listCol.noNulls == false && listCol.isNull[i]) {
                        builder.appendNull();
                        continue;
                    }
                    int start = (int) listCol.offsets[i];
                    int len = (int) listCol.lengths[i];
                    if (countNonNullElements(child, start, len) == 0) {
                        builder.appendNull();
                        continue;
                    }
                    builder.beginPositionEntry();
                    for (int j = 0; j < len; j++) {
                        int idx = start + j;
                        if (child.noNulls == false && child.isNull[idx]) {
                            continue; // null element: skip, like the Parquet list decode
                        }
                        builder.appendLong(child.vector[idx]);
                    }
                    builder.endPositionEntry();
                }
                return builder.build();
            }
        }

        private Block createListDoubleBlock(ListColumnVector listCol, int rowCount) {
            ColumnVector child = listCol.child;
            double d64ScaleFactor = child instanceof Decimal64ColumnVector d64 ? Math.pow(10, d64.scale) : 0;
            try (var builder = blockFactory.newDoubleBlockBuilder(rowCount)) {
                for (int i = 0; i < rowCount; i++) {
                    if (listCol.noNulls == false && listCol.isNull[i]) {
                        builder.appendNull();
                        continue;
                    }
                    int start = (int) listCol.offsets[i];
                    int len = (int) listCol.lengths[i];
                    if (countNonNullElements(child, start, len) == 0) {
                        builder.appendNull();
                        continue;
                    }
                    builder.beginPositionEntry();
                    for (int j = 0; j < len; j++) {
                        int idx = start + j;
                        if (child.noNulls == false && child.isNull[idx]) {
                            continue; // null element: skip, like the Parquet list decode
                        }
                        builder.appendDouble(readDoubleFrom(child, idx, d64ScaleFactor));
                    }
                    builder.endPositionEntry();
                }
                return builder.build();
            }
        }

        private static double readDoubleFrom(ColumnVector vector, int idx, double d64ScaleFactor) {
            if (vector instanceof DoubleColumnVector dv) {
                return dv.vector[idx];
            } else if (vector instanceof DecimalColumnVector decV) {
                return decV.vector[idx].doubleValue();
            } else if (vector instanceof Decimal64ColumnVector d64) {
                return d64.vector[idx] / d64ScaleFactor;
            }
            throw new IllegalArgumentException("Unsupported list element type: " + vector.getClass().getSimpleName());
        }

        private Block createListBooleanBlock(ListColumnVector listCol, int rowCount) {
            LongColumnVector child = (LongColumnVector) listCol.child;
            try (var builder = blockFactory.newBooleanBlockBuilder(rowCount)) {
                for (int i = 0; i < rowCount; i++) {
                    if (listCol.noNulls == false && listCol.isNull[i]) {
                        builder.appendNull();
                        continue;
                    }
                    int start = (int) listCol.offsets[i];
                    int len = (int) listCol.lengths[i];
                    if (countNonNullElements(child, start, len) == 0) {
                        builder.appendNull();
                        continue;
                    }
                    builder.beginPositionEntry();
                    for (int j = 0; j < len; j++) {
                        int idx = start + j;
                        if (child.noNulls == false && child.isNull[idx]) {
                            continue; // null element: skip, like the Parquet list decode
                        }
                        builder.appendBoolean(child.vector[idx] != 0);
                    }
                    builder.endPositionEntry();
                }
                return builder.build();
            }
        }

        /**
         * LIST&lt;datetime&gt; decode. Null elements are skipped — never emitted as epoch 0 —
         * matching the Parquet list decode ({@code ParquetColumnDecoding.readListRow} appends
         * only defined elements); a row whose elements are all null (or an empty/null list) is a
         * null position. The string&rarr;datetime coercion arm parses each element via the shared
         * scalar with the declared format (ISO default); a parse failure follows the read's error
         * policy with {@code castBlock}'s multi-value rule — the element is removed and warned about,
         * the readable ones kept (the entry opens lazily on the first, so a row with none is a null
         * position), the row dropped under {@code skip_row}, or the failure propagates under
         * {@code fail_fast}.
         */
        private Block createListDatetimeBlock(
            ListColumnVector listCol,
            int rowCount,
            TypeDescription elementFileType,
            DateFormatter dateFormatter,
            String columnName,
            @Nullable IntConsumer failedPositionSink
        ) {
            ColumnVector child = listCol.child;
            // Same discriminator as the flat datetime path: ORC DATE elements store days (scale to
            // millis); integer elements declared `datetime` are already epoch millis (reinterpret).
            long scale = elementFileType == null || elementFileType.getCategory() == TypeDescription.Category.DATE ? MILLIS_PER_DAY : 1L;
            boolean skipRow = failedPositionSink != null;
            try (var builder = blockFactory.newLongBlockBuilder(rowCount)) {
                for (int i = 0; i < rowCount; i++) {
                    if (listCol.noNulls == false && listCol.isNull[i]) {
                        builder.appendNull();
                        continue;
                    }
                    int start = (int) listCol.offsets[i];
                    int len = (int) listCol.lengths[i];
                    boolean open = false;
                    for (int j = 0; j < len; j++) {
                        int idx = start + j;
                        if (child.noNulls == false && child.isNull[idx]) {
                            continue; // null element: skip, like the Parquet list decode
                        }
                        long millis;
                        if (child instanceof TimestampColumnVector ts) {
                            millis = ts.getTime(idx);
                        } else if (child instanceof LongColumnVector lv) {
                            millis = lv.vector[idx] * scale;
                        } else if (child instanceof BytesColumnVector bv) {
                            String value = new String(
                                bv.vector[idx],
                                bv.start[idx],
                                bv.length[idx],
                                java.nio.charset.StandardCharsets.UTF_8
                            );
                            try {
                                millis = DeclaredTypeCoercions.parseDatetimeMillis(value, dateFormatter);
                            } catch (IllegalArgumentException | DateTimeException e) {
                                if (skipRow) {
                                    DeclaredTypeCoercions.onCoercionFailure(
                                        columnName,
                                        DataType.KEYWORD,
                                        DataType.DATETIME,
                                        e,
                                        coercionWarnings()
                                    );
                                    failedPositionSink.accept(i);
                                    break;
                                }
                                DeclaredTypeCoercions.onCoercionFailure(
                                    columnName,
                                    DataType.KEYWORD,
                                    DataType.DATETIME,
                                    e,
                                    coercionWarnings(),
                                    true
                                );
                                continue;
                            }
                        } else {
                            throw new IllegalArgumentException(
                                "Unsupported list child type for DATETIME: " + child.getClass().getSimpleName()
                            );
                        }
                        if (open == false) {
                            builder.beginPositionEntry();
                            open = true;
                        }
                        builder.appendLong(millis);
                    }
                    if (open) {
                        builder.endPositionEntry();
                    } else {
                        // An empty list, all-null elements, or no element parsed: a null position.
                        builder.appendNull();
                    }
                }
                return builder.build();
            }
        }

        private Block createDoubleBlock(
            ColumnVector vector,
            int rowCount,
            boolean effectiveNoNulls,
            BitSet effectiveNulls,
            boolean effectiveRepeating,
            boolean expandRepeating
        ) {
            if (vector instanceof DoubleColumnVector doubleVector) {
                return ColumnBlockConversions.doubleColumn(
                    blockFactory,
                    doubleValuesFor(doubleVector, rowCount, expandRepeating),
                    rowCount,
                    effectiveNoNulls,
                    effectiveRepeating,
                    effectiveNulls,
                    true
                );
            } else if (vector instanceof DecimalColumnVector decVector) {
                return createDecimalDoubleBlock(decVector, rowCount, effectiveNoNulls, effectiveNulls, effectiveRepeating);
            } else if (vector instanceof Decimal64ColumnVector dec64Vector) {
                // Decimal64ColumnVector extends LongColumnVector — must check before LongColumnVector
                return createDecimal64DoubleBlock(dec64Vector, rowCount, effectiveNoNulls, effectiveNulls, effectiveRepeating);
            } else if (vector instanceof LongColumnVector longVector) {
                return ColumnBlockConversions.doubleColumnFromLongs(
                    blockFactory,
                    longValuesFor(longVector, rowCount, expandRepeating),
                    rowCount,
                    effectiveNoNulls,
                    effectiveRepeating,
                    effectiveNulls
                );
            }
            throw new IllegalArgumentException("Unsupported column type: " + vector.getClass().getSimpleName());
        }

        /**
         * Converts a {@link DecimalColumnVector} (arbitrary precision) to a double block.
         * Each element is a {@code HiveDecimalWritable} whose {@code doubleValue()} returns the
         * properly scaled value. Precision loss beyond ~15 significant digits is inherent to double.
         */
        private Block createDecimalDoubleBlock(
            DecimalColumnVector decVector,
            int rowCount,
            boolean effectiveNoNulls,
            BitSet effectiveNulls,
            boolean effectiveRepeating
        ) {
            if (effectiveRepeating) {
                if (effectiveNoNulls == false && (decVector.isNull[0] || (effectiveNulls != null && effectiveNulls.get(0)))) {
                    return blockFactory.newConstantNullBlock(rowCount);
                }
                return blockFactory.newConstantDoubleBlockWith(decVector.vector[0].doubleValue(), rowCount);
            }
            boolean readFromZero = decVector.isRepeating;
            try (var builder = blockFactory.newDoubleBlockBuilder(rowCount)) {
                for (int i = 0; i < rowCount; i++) {
                    if (effectiveNoNulls == false && effectiveNulls.get(i)) {
                        builder.appendNull();
                    } else {
                        builder.appendDouble(decVector.vector[readFromZero ? 0 : i].doubleValue());
                    }
                }
                return builder.build();
            }
        }

        /**
         * Converts a {@link Decimal64ColumnVector} (precision &le; 18) to a double block.
         * Values are stored as unscaled longs; dividing by 10^scale recovers the decimal value.
         */
        private Block createDecimal64DoubleBlock(
            Decimal64ColumnVector dec64Vector,
            int rowCount,
            boolean effectiveNoNulls,
            BitSet effectiveNulls,
            boolean effectiveRepeating
        ) {
            double scaleFactor = Math.pow(10, dec64Vector.scale);
            if (effectiveRepeating) {
                if (effectiveNoNulls == false && (dec64Vector.isNull[0] || (effectiveNulls != null && effectiveNulls.get(0)))) {
                    return blockFactory.newConstantNullBlock(rowCount);
                }
                return blockFactory.newConstantDoubleBlockWith(dec64Vector.vector[0] / scaleFactor, rowCount);
            }
            boolean readFromZero = dec64Vector.isRepeating;
            try (var builder = blockFactory.newDoubleBlockBuilder(rowCount)) {
                for (int i = 0; i < rowCount; i++) {
                    if (effectiveNoNulls == false && effectiveNulls.get(i)) {
                        builder.appendNull();
                    } else {
                        builder.appendDouble(dec64Vector.vector[readFromZero ? 0 : i] / scaleFactor);
                    }
                }
                return builder.build();
            }
        }

        private Block createBytesRefBlock(
            ColumnVector vector,
            int rowCount,
            boolean effectiveNoNulls,
            BitSet effectiveNulls,
            boolean effectiveRepeating
        ) {
            Check.isTrue(vector instanceof BytesColumnVector, "Unsupported column type: " + vector.getClass().getSimpleName());
            BytesColumnVector bytesVector = (BytesColumnVector) vector;
            if (effectiveRepeating) {
                if (effectiveNoNulls == false && (bytesVector.isNull[0] || (effectiveNulls != null && effectiveNulls.get(0)))) {
                    return blockFactory.newConstantNullBlock(rowCount);
                }
                return blockFactory.newConstantBytesRefBlockWith(
                    Utf8Sanitizer.sanitize(
                        new org.apache.lucene.util.BytesRef(bytesVector.vector[0], bytesVector.start[0], bytesVector.length[0])
                    ),
                    rowCount
                );
            }
            // If the underlying vector is repeating but the leaf isn't (ancestor nulls forced us
            // here), positions >0 hold stale bytes. Read from position 0 for every non-null row.
            boolean readFromZero = vector.isRepeating;
            try (var builder = blockFactory.newBytesRefBlockBuilder(rowCount)) {
                for (int i = 0; i < rowCount; i++) {
                    if (effectiveNoNulls == false && effectiveNulls.get(i)) {
                        builder.appendNull();
                    } else {
                        int idx = readFromZero ? 0 : i;
                        builder.appendBytesRef(
                            Utf8Sanitizer.sanitize(
                                new org.apache.lucene.util.BytesRef(
                                    bytesVector.vector[idx],
                                    bytesVector.start[idx],
                                    bytesVector.length[idx]
                                )
                            )
                        );
                    }
                }
                return builder.build();
            }
        }

        private Block createDatetimeBlock(
            ColumnVector vector,
            int rowCount,
            boolean effectiveNoNulls,
            BitSet effectiveNulls,
            boolean effectiveRepeating,
            TypeDescription leafType,
            DateFormatter dateFormatter,
            String columnName,
            @Nullable IntConsumer failedPositionSink
        ) {
            if (vector instanceof TimestampColumnVector tsVector) {
                if (effectiveRepeating) {
                    if (effectiveNoNulls == false && (tsVector.isNull[0] || (effectiveNulls != null && effectiveNulls.get(0)))) {
                        return blockFactory.newConstantNullBlock(rowCount);
                    }
                    return blockFactory.newConstantLongBlockWith(tsVector.getTime(0), rowCount);
                }
                long[] millis = new long[rowCount];
                // Under !effectiveRepeating but vector.isRepeating, only position 0 is meaningful;
                // positions where leafNulls is set are skipped downstream so stale reads are OK.
                if (vector.isRepeating) {
                    long t0 = tsVector.getTime(0);
                    for (int i = 0; i < rowCount; i++) {
                        millis[i] = t0;
                    }
                } else {
                    for (int i = 0; i < rowCount; i++) {
                        millis[i] = tsVector.getTime(i);
                    }
                }
                if (effectiveNoNulls) {
                    return blockFactory.newLongArrayVector(millis, rowCount).asBlock();
                }
                return blockFactory.newLongArrayBlock(millis, rowCount, null, effectiveNulls, Block.MvOrdering.UNORDERED);
            } else if (vector instanceof LongColumnVector longVector) {
                // Two file types land here and need opposite scaling: an ORC DATE stores days since
                // epoch (scale to millis), while an integer column declared `datetime`
                // (DeclaredTypeCoercions LONG->DATETIME) already stores epoch millis (reinterpret,
                // no scaling). The file schema's leaf category is the discriminator; DATE is the
                // historical default for a null leaf type (pre-coercion, DATE was the only
                // LongColumnVector source that mapped to DATETIME).
                long scale = leafType == null || leafType.getCategory() == TypeDescription.Category.DATE ? MILLIS_PER_DAY : 1L;
                if (effectiveRepeating) {
                    if (effectiveNoNulls == false && (longVector.isNull[0] || (effectiveNulls != null && effectiveNulls.get(0)))) {
                        return blockFactory.newConstantNullBlock(rowCount);
                    }
                    return blockFactory.newConstantLongBlockWith(longVector.vector[0] * scale, rowCount);
                }
                long[] millis = new long[rowCount];
                if (vector.isRepeating) {
                    long v0 = longVector.vector[0] * scale;
                    for (int i = 0; i < rowCount; i++) {
                        millis[i] = v0;
                    }
                } else {
                    for (int i = 0; i < rowCount; i++) {
                        millis[i] = longVector.vector[i] * scale;
                    }
                }
                if (effectiveNoNulls) {
                    return blockFactory.newLongArrayVector(millis, rowCount).asBlock();
                }
                return blockFactory.newLongArrayBlock(millis, rowCount, null, effectiveNulls, Block.MvOrdering.UNORDERED);
            } else if (vector instanceof BytesColumnVector bytesVector) {
                // Declared string->datetime coercion: parse each value with the column's declared
                // format (ISO default) via the shared DeclaredTypeCoercions scalar - the same
                // conversion the text readers apply at parse time. A parse failure follows the
                // read's error policy through onCoercionFailure: fail_fast propagates, anything
                // else nulls the cell + warns — the same per-cell outcome as castBlock.
                boolean skipRow = failedPositionSink != null;
                try (var builder = blockFactory.newLongBlockBuilder(rowCount)) {
                    for (int i = 0; i < rowCount; i++) {
                        int idx = bytesVector.isRepeating ? 0 : i;
                        boolean isNull = (effectiveNoNulls == false && effectiveNulls != null && effectiveNulls.get(i))
                            || (bytesVector.noNulls == false && bytesVector.isNull[idx]);
                        if (isNull) {
                            builder.appendNull();
                        } else {
                            String value = new String(
                                bytesVector.vector[idx],
                                bytesVector.start[idx],
                                bytesVector.length[idx],
                                java.nio.charset.StandardCharsets.UTF_8
                            );
                            try {
                                builder.appendLong(DeclaredTypeCoercions.parseDatetimeMillis(value, dateFormatter));
                            } catch (IllegalArgumentException | DateTimeException e) {
                                DeclaredTypeCoercions.onCoercionFailure(
                                    columnName,
                                    DataType.KEYWORD,
                                    DataType.DATETIME,
                                    e,
                                    coercionWarnings()
                                );
                                if (skipRow) failedPositionSink.accept(i);
                                builder.appendNull();
                            }
                        }
                    }
                    return builder.build();
                }
            }
            return blockFactory.newConstantNullBlock(rowCount);
        }

        @Override
        public void close() throws IOException {
            try {
                rows.close();
            } finally {
                try {
                    reader.close();
                } finally {
                    if (rowBatchBytes > 0) {
                        blockFactory.breaker().addWithoutBreaking(-rowBatchBytes);
                        rowBatchBytes = 0;
                    }
                }
            }
        }
    }

    private static class RowLimitingIterator implements CloseableIterator<Page> {
        private final CloseableIterator<Page> delegate;
        private int remaining;

        RowLimitingIterator(CloseableIterator<Page> delegate, int rowLimit) {
            if (rowLimit <= 0) {
                throw new QlIllegalArgumentException("rowLimit must be positive, got: " + rowLimit);
            }
            this.delegate = delegate;
            this.remaining = rowLimit;
        }

        @Override
        public boolean hasNext() {
            if (remaining <= 0) {
                return false;
            }
            return delegate.hasNext();
        }

        @Override
        public Page next() {
            if (hasNext() == false) {
                throw new NoSuchElementException();
            }
            Page page = delegate.next();
            int rows = page.getPositionCount();
            if (rows > remaining) {
                Page truncated;
                try {
                    truncated = page.slice(0, remaining);
                } finally {
                    page.releaseBlocks();
                }
                page = truncated;
                remaining = 0;
                try {
                    delegate.close();
                } catch (IOException e) {
                    throw new UncheckedIOException("Failed to close ORC reader", e);
                }
            } else {
                remaining -= rows;
            }
            return page;
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }

}
