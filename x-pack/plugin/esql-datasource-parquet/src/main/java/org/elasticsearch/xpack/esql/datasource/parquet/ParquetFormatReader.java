/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.util.BytesRef;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.bytes.ByteBufferInputStream;
import org.apache.parquet.bytes.BytesUtils;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ColumnReader;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.EncodingStats;
import org.apache.parquet.column.impl.ColumnReadStoreImpl;
import org.apache.parquet.column.page.DictionaryPageReadStore;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.crypto.FileDecryptionProperties;
import org.apache.parquet.crypto.InternalFileDecryptor;
import org.apache.parquet.crypto.ParquetCryptoRuntimeException;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.compat.RowGroupFilter;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.format.FileCryptoMetaData;
import org.apache.parquet.format.Util;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.metadata.FileMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.io.InputFile;
import org.apache.parquet.io.SeekableInputStream;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.ColumnOrder;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.time.DateFormatter;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.LocalCircuitBreaker;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.UninitializedArrays;
import org.elasticsearch.compute.data.Utf8Sanitizer;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetBloomProbe.ProbeResult;
import org.elasticsearch.xpack.esql.datasources.ExternalSourceSettings;
import org.elasticsearch.xpack.esql.datasources.FormatNameResolver;
import org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer;
import org.elasticsearch.xpack.esql.datasources.SplitStats;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalByteCache;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheSettings;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.cache.ParsedFooterCache;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownLiteralConversion;
import org.elasticsearch.xpack.esql.datasources.spi.AdmissionTracker;
import org.elasticsearch.xpack.esql.datasources.spi.AggregatePushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnBlockConversions;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractorAware;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractorProducer;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnarRowDropHelper;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.DirectBufferFactory;
import org.elasticsearch.xpack.esql.datasources.spi.DirectReadBuffer;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThreshold;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThresholdAware;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionRequest;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadCounters;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.HeapEstimates;
import org.elasticsearch.xpack.esql.datasources.spi.NodeByteBudget;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.QueryAdmission;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SharedErrorBudget;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceStatistics;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.DateTimeException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.IntConsumer;
import java.util.stream.Collectors;

/**
 * FormatReader implementation for Parquet files.
 *
 * <p>Uses Parquet's native ParquetFileReader with our StorageObject abstraction.
 * Produces ESQL Page batches directly without requiring Arrow as an intermediate format.
 *
 * <p>Key features:
 * <ul>
 *   <li>Works with any StorageProvider (HTTP, S3, local)</li>
 *   <li>Efficient columnar reading with column projection</li>
 *   <li>No Hadoop dependencies in the core path</li>
 *   <li>Direct conversion from Parquet to ESQL blocks</li>
 * </ul>
 */
public class ParquetFormatReader implements RangeAwareFormatReader, ColumnExtractorAware, DynamicThresholdAware {

    private static final Logger logger = LogManager.getLogger(ParquetFormatReader.class);

    /**
     * Node-wide cache of parsed Parquet footers. One instance is created by the root reader (the
     * node-wide lazy singleton the {@code FormatReaderRegistry} builds from node {@code Settings})
     * and shared by reference with every derived reader (see the copy constructors), so producer
     * threads spawned from different reader instances (e.g., across concurrent queries) still
     * coalesce footer parses.
     */
    private final ParsedFooterCache<ParsedParquetFooter> parsedFooters;

    /**
     * Derived split ranges for a cached footer, same key and TTL as {@link #parsedFooters}.
     * Shared by every derived reader. A third budget of {@code esql.external.cache.footer.parsed.size}:
     * the byte cache, the parsed footer, and these ranges can each hold that much.
     */
    private final ParsedFooterCache<CachedSplitRanges> splitRanges;

    /**
     * Node-wide cache of raw footer tail bytes, paired with {@link #parsedFooters} (same key type,
     * same TTL) and shared across derived readers the same way. Handed to every
     * {@link ParquetStorageObjectAdapter} this reader creates.
     */
    private final FooterByteCache footerBytes;

    /**
     * Sanity cap on trailer-declared footer GETs. Production uses {@link #MAX_FOOTER_READ_BYTES};
     * tests may lower it via the package-private constructor.
     */
    private final int maxFooterReadBytes;

    /**
     * Most columns schema resolution may materialise for one file, counted after nested groups are flattened. Seeded
     * from {@code esql.external.schema_max_fields} and overridden by a dataset's {@code schema_max_fields}.
     */
    private final int schemaMaxFields;

    /**
     * Size of the {@code esql_external_io} pool. Preload single-GET admission divides the free
     * node budget by this so concurrent opens share the room.
     */
    private final int externalIoThreads;

    /**
     * Node-wide cap on retained Parquet I/O bytes ({@code heap / 8}). Shared by every derived
     * reader the same way as the footer caches, so concurrent queries compete for one budget.
     */
    private final ParquetIoWatermark ioWatermark;

    /**
     * Node-wide pool of parquet-mr heap {@code ByteBuffer}s. Shared by derived readers the same
     * way as {@link #ioWatermark}, so sequential file opens reuse arrays instead of churning a
     * file-count-scaled trail of dead heap buffers into the parent breaker.
     */
    private final PoolingHeapByteBufferAllocator heapBufferPool;

    private final BlockFactory blockFactory;
    private final FilterCompat.Filter pushedFilter;
    private final ParquetPushedExpressions pushedExpressions;
    @Nullable
    private final ParquetPushedExpressions pruningExpressions;
    private final boolean forceBaselinePath;
    /**
     * Test-only. When true, open skips {@link FilterLevelUsefulness} and preloads every predicate
     * dictionary/bloom page (null masks — today's behaviour). Other {@code with*} copies reset
     * this to false, so {@link #withSkipFilterLevelUsefulness} must be the last wither applied.
     * Production constructors leave it false.
     */
    private final boolean skipFilterLevelUsefulness;
    private final boolean optimizedReader;
    private final DynamicThreshold dynamicThreshold;
    /** Declared per-column date parse patterns (physical name &rarr; pattern); see {@link #withDeclaredDateFormats}. */
    private final Map<String, String> declaredDateFormats;
    /** Physical names of declared-type columns (licensed to narrow toward their target); see {@link #withDeclaredTypeColumns}. */
    private final Set<String> declaredTypeColumns;
    /** The list to expand, {@code null} for none; see {@link #withExpansion}. */
    @Nullable
    private final ExpansionRequest expansion;
    // Shared across all iterators created by this reader: holds lazy decompressor instances and
    // pays the per-codec init cost once. The factory is stateless across files/row groups.
    private final PlainCompressionCodecFactory codecFactory = new PlainCompressionCodecFactory();

    static final long DEFAULT_ROW_GROUP_MACRO_SPLIT_TARGET_BYTES = 32L * 1024 * 1024;

    /**
     * Bytes prefetched from the tail of a Parquet file to cover the footer in a single read on both
     * {@link #metadataAsync} and the synchronous {@link #readFooterFromStorage} path. The Parquet
     * trailer is 8 bytes (4-byte little-endian footer length + 4-byte {@code PAR1} magic); footers
     * for typical files fit comfortably within this window, so a single tail read suffices. When a
     * footer exceeds this window a second exact-range read is issued.
     */
    static final int FOOTER_TAIL_PREFETCH_BYTES = 64 * 1024;

    /**
     * Maximum object length for which {@link #readFooterFromStorage} issues a single whole-file
     * {@code [0, length)} read instead of a {@link #FOOTER_TAIL_PREFETCH_BYTES} tail read. Files up
     * to this size avoid a second GET when a small file carries a wide footer, while bounding any
     * unused prefix below one {@code readTailDirect} chunk and the G1 humongous-object threshold.
     * Deliberately wider than {@link #loadFooterAsync}'s {@link #FOOTER_TAIL_PREFETCH_BYTES} tail
     * prefetch; larger files always read the 64 KiB tail first.
     */
    static final int SYNC_WHOLE_FILE_FOOTER_MAX_BYTES = 256 * 1024;

    /** The 4-byte magic that both opens and closes a (non-encrypted) Parquet file. */
    private static final byte[] PARQUET_MAGIC = { 'P', 'A', 'R', '1' };

    /** Length of the Parquet trailer: 4-byte footer length + 4-byte magic. */
    private static final int PARQUET_TRAILER_BYTES = 8;

    /**
     * Sanity cap on a trailer-declared footer GET ({@code F+8}). Larger than this is an invalid
     * Parquet file (HTTP 400) and is rejected before the second GET. Not a cache size and not a
     * data-page limit. Same value as {@link ExternalSourceSettings#BLOB_STORE_GET_SIZE_BYTES} so
     * an exact-range footer GET stays inside the {@code C × B} in-flight GET accounting. The cap
     * covers the whole allocated region including the trailer, and the GET size already leaves
     * room for the array header, so the footer buffer occupies at most 8 MiB of heap.
     */
    static final int MAX_FOOTER_READ_BYTES = ExternalSourceSettings.BLOB_STORE_GET_SIZE_BYTES;

    /**
     * parquet-mr's row-group filter levels when every dictionary page the DICTIONARY level would read
     * is pre-warmed: STATISTICS + DICTIONARY + BLOOMFILTER mirrors parquet-mr's defaults when
     * {@code useColumnIndexFilter} is disabled, matching what {@code readNextFilteredRowGroup()} used
     * to skip at row-group level on the previous read path.
     */
    private static final List<RowGroupFilter.FilterLevel> ALL_ROW_GROUP_FILTER_LEVELS = List.of(
        RowGroupFilter.FilterLevel.STATISTICS,
        RowGroupFilter.FilterLevel.DICTIONARY,
        RowGroupFilter.FilterLevel.BLOOMFILTER
    );

    /** {@link #ALL_ROW_GROUP_FILTER_LEVELS} minus DICTIONARY; see {@link #dictionaryFilterLevelApplies}. */
    private static final List<RowGroupFilter.FilterLevel> ROW_GROUP_FILTER_LEVELS_WITHOUT_DICTIONARY = List.of(
        RowGroupFilter.FilterLevel.STATISTICS,
        RowGroupFilter.FilterLevel.BLOOMFILTER
    );

    /** {@link #ALL_ROW_GROUP_FILTER_LEVELS} minus BLOOMFILTER; see {@link #bloomFilterLevelApplies}. */
    private static final List<RowGroupFilter.FilterLevel> ROW_GROUP_FILTER_LEVELS_WITHOUT_BLOOM = List.of(
        RowGroupFilter.FilterLevel.STATISTICS,
        RowGroupFilter.FilterLevel.DICTIONARY
    );

    /** Footer-only STATISTICS pass before dictionary/bloom preload, and groups where neither level is pre-warmed. */
    private static final List<RowGroupFilter.FilterLevel> ROW_GROUP_FILTER_LEVELS_STATISTICS_ONLY = List.of(
        RowGroupFilter.FilterLevel.STATISTICS
    );

    private static final List<RowGroupFilter.FilterLevel> ROW_GROUP_FILTER_LEVELS_BLOOM_ONLY = List.of(
        RowGroupFilter.FilterLevel.BLOOMFILTER
    );

    /** Clears both footer caches held by this reader. Intended for test isolation only. */
    void clearFooterCachesForTests() {
        parsedFooters.invalidateAll();
        splitRanges.invalidateAll();
        footerBytes.invalidateAll();
    }

    /** Clears parsed footer and split caches while retaining {@link FooterByteCache}. Test isolation only. */
    void clearParsedFootersForTests() {
        parsedFooters.invalidateAll();
        splitRanges.invalidateAll();
    }

    /** Peeks a cached parsed footer. Test assertions only. */
    ParquetMetadata parsedFooterForTests(FooterByteCache.Key key) {
        ParsedParquetFooter footer = parsedFooters.get(key);
        return footer == null ? null : footer.metadata();
    }

    /** Seeds the parsed-footer cache as the sync loader would. Test setup only. Flags are unset, so every bound stays servable. */
    void seedParsedFooterForTests(FooterByteCache.Key key, ParquetMetadata footer) {
        parsedFooters.put(key, ParsedParquetFooter.withoutExactness(footer));
    }

    /** The footer byte cache shared by this reader and all readers derived from it. */
    FooterByteCache footerBytes() {
        return footerBytes;
    }

    /** The footer byte cache shared by this reader and all readers derived from it. Test assertions only. */
    FooterByteCache footerByteCacheForTests() {
        return footerBytes;
    }

    @Override
    public double maxCacheFillRatio() {
        double max = fillRatio(footerBytes.weightBytes(), footerBytes.maxWeightBytes());
        max = Math.max(max, fillRatio(parsedFooters.weightBytes(), parsedFooters.maxWeightBytes()));
        max = Math.max(max, fillRatio(splitRanges.weightBytes(), splitRanges.maxWeightBytes()));
        return max;
    }

    private static double fillRatio(long weightBytes, long maxWeightBytes) {
        return maxWeightBytes > 0L ? (double) weightBytes / maxWeightBytes : 0.0;
    }

    /**
     * Estimated heap footprint of a parsed {@link ParquetMetadata}, used as the
     * {@link ParsedFooterCache} weigher. A structural estimate: a fixed base for the metadata
     * shell, the measured size of the file-level key-value metadata, and a per-row-group base
     * plus a few hundred bytes per column chunk (a {@code ColumnChunkMetaData} with statistics is
     * a few-hundred-byte object graph). Chosen to stay conservative (over-estimate), since
     * precision only affects budget utilization, never correctness.
     * <p>
     * The per-column term dominates for typical files, so column count, not file size, decides
     * how many footers fit. The parsed-cache default is sized against that and the target
     * tiny-file working set (see {@link ExternalSourceCacheSettings#FOOTER_PARSED_CACHE_SIZE}),
     * so the two must be revisited together: lowering the budget or raising this estimate shrinks
     * how much of a dataset survives from resolution through to execution.
     * <p>
     * Key-value metadata is measured rather than assumed because it is the one component with no
     * structural bound. Writers stash arbitrary payloads there (Spark, Iceberg and pandas all
     * write full schema documents as JSON), {@link ParquetMetadata} retains them as Strings for
     * the entry's whole lifetime, and a fixed base would let a single such footer occupy a large
     * multiple of its estimate.
     */
    static long estimateParsedFooterWeightBytes(ParsedParquetFooter footer) {
        return estimateFooterWeightBytes(footer.metadata());
    }

    static long estimateFooterWeightBytes(ParquetMetadata footer) {
        FileMetaData fileMetaData = footer.getFileMetaData();
        long weight = 4096 + estimateKeyValueMetadataBytes(fileMetaData.getKeyValueMetaData());
        List<BlockMetaData> rowGroups = footer.getBlocks();
        if (rowGroups.isEmpty()) {
            // A row-group-less footer (an empty file) still retains the full MessageType, and with no column
            // chunks to charge for nothing else scales with schema width. The per-chunk term below is set high
            // enough to absorb the schema for any file that has at least one row group; with none, price it here
            // so a wide empty file cannot weigh the same as a narrow one.
            weight += fileMetaData.getSchema().getColumns().size() * 512L;
        }
        for (BlockMetaData rowGroup : rowGroups) {
            weight += 1024 + rowGroup.getColumns().size() * 512L;
        }
        return weight;
    }

    /**
     * Heap estimate for cached split ranges. Counts each stat key, each string value, and the typed
     * {@link SplitStats} kept beside the map. A non-string value is charged a fixed 32 bytes, so a
     * stat value with a large object graph can still weigh less than it retains. An entry heavier
     * than the budget is not stored, and that file rebuilds its ranges on the next query.
     */
    static long estimateSplitRangeWeightBytes(CachedSplitRanges cached) {
        long weight = 256;
        if (cached.fileColumnTypes != null) {
            weight += cached.fileColumnTypes.size() * 64L;
        }
        for (SplitRange range : cached.ranges) {
            weight += 128;
            for (Map.Entry<String, Object> entry : range.statistics().entrySet()) {
                weight += 64;
                String key = entry.getKey();
                if (key != null) {
                    weight += 2L * key.length();
                }
                Object value = entry.getValue();
                if (value instanceof CharSequence text) {
                    weight += 2L * text.length();
                } else {
                    weight += 32;
                }
            }
            if (range.splitStats() instanceof SplitStats stats) {
                weight += 128 + stats.columnCount() * 64L;
            }
        }
        return weight;
    }

    /**
     * Ranges derived from one footer, plus the column types for the {@code schemaMaxFields} they
     * were flattened under. A reader with a different cap recomputes types and reuses the ranges.
     */
    private record CachedSplitRanges(List<SplitRange> ranges, int schemaMaxFields, @Nullable Map<String, DataType> fileColumnTypes) {}

    /**
     * Retained size of a footer's key-value metadata map. Counts two bytes per character (the
     * UTF-16 worst case; compact Latin-1 strings cost half that) plus a per-entry allowance for
     * the two String headers and the map node.
     */
    static long estimateKeyValueMetadataBytes(Map<String, String> keyValueMetaData) {
        if (keyValueMetaData == null) {
            return 0;
        }
        long bytes = 0;
        for (Map.Entry<String, String> entry : keyValueMetaData.entrySet()) {
            bytes += 64;
            if (entry.getKey() != null) {
                bytes += 2L * entry.getKey().length();
            }
            if (entry.getValue() != null) {
                bytes += 2L * entry.getValue().length();
            }
        }
        return bytes;
    }

    /**
     * Shared decompressor factory exposed to {@link ParquetColumnExtractor} so it can build
     * row-group readers via {@link PrefetchedRowGroupBuilder} without re-instantiating its own
     * factory. Package-private on purpose: the extractor lives in this package and is the only
     * collaborator that needs it.
     */
    PlainCompressionCodecFactory codecFactory() {
        return codecFactory;
    }

    /**
     * Declared date parse pattern for one physical column, resolved to a {@link DateFormatter} —
     * the same formatter {@link #buildColumnInfos} hands the eager decode paths. Package-private
     * for {@link ParquetColumnExtractor}, whose deferred string&rarr;datetime coercion must parse
     * with the column's declared {@code format} rather than the ISO default. Returns {@code null}
     * when the column has no declared format.
     */
    @Nullable
    DateFormatter declaredDateFormatterFor(String physicalColumnName) {
        String pattern = declaredDateFormats.get(physicalColumnName);
        return pattern == null ? null : DateFormatter.forPattern(pattern);
    }

    /**
     * Whether one physical column's target type came from an explicit declaration (vs inference) — the licence for a
     * lossy read-coercion toward it. Package-private for {@link ParquetColumnExtractor}, whose deferred-extraction
     * coercion must make the same declared-vs-inferred null-fill decision as {@link #validatePlannerTypesAgainstFile}:
     * a declared column keeps the {@link DeclaredTypeCoercions#supports} escape, an inferred one may only widen.
     */
    boolean isDeclaredTypeColumn(String physicalColumnName) {
        return declaredTypeColumns.contains(physicalColumnName);
    }

    /**
     * Resolves the {@link ColumnInfo} for a column by name within a parquet {@link MessageType},
     * applying the same primitive-type mapping that the iterator uses (see
     * {@link #convertParquetTypeToEsql}). Returns {@code null} when the column is absent or maps
     * to {@link DataType#UNSUPPORTED} / {@link DataType#NULL}. A {@code null} result is not a
     * caller error: {@link ParquetColumnExtractor} emits a constant-null block for that column
     * rather than throwing. The returned descriptor carries {@code maxRepetitionLevel} so callers
     * can route flat vs list paths off of it.
     * <p>
     * {@code columnName} may be a dotted struct-leaf path (e.g. {@code "event.action"}), resolved
     * like the projection does it ({@link ExpansionPlan#findColumn}), so both bind the same leaf.
     * <p>
     * Package-private because {@link ParquetColumnExtractor} is the only collaborator and we
     * deliberately keep this primitive-type mapping single-sourced — duplicating it in the
     * extractor risks subtle type drift the next time a logical type is added.
     */
    static ColumnInfo resolveColumnInfo(MessageType schema, String columnName) {
        String[] fieldPath = ExpansionPlan.findColumn(schema, columnName);
        if (fieldPath == null) {
            return null;
        }
        DataType esqlType = convertParquetTypeToEsql(schema.getType(fieldPath));
        if (esqlType == DataType.UNSUPPORTED || esqlType == DataType.NULL) {
            return null;
        }
        ColumnDescriptor descriptor = firstLeaf(schema, fieldPath);
        if (descriptor == null) {
            return null;
        }
        PrimitiveType prim = descriptor.getPrimitiveType();
        return new ColumnInfo(
            descriptor,
            prim.getPrimitiveTypeName(),
            esqlType,
            descriptor.getMaxDefinitionLevel(),
            descriptor.getMaxRepetitionLevel(),
            prim.getLogicalTypeAnnotation()
        );
    }

    /**
     * Production root constructor: builds the footer caches from node settings. Invoked once per
     * node by {@code ParquetDataSourcePlugin.formatReaders} through the registry's lazy supplier;
     * every reader derived from this one (via the {@code with*} methods) shares the caches.
     */
    public ParquetFormatReader(Settings settings, BlockFactory blockFactory) {
        this(settings, blockFactory, null);
    }

    /**
     * Production root with a DSM-owned byte budget so CRR tickets and look-ahead {@code tryAdmit}
     * share one node cap.
     */
    public ParquetFormatReader(Settings settings, BlockFactory blockFactory, @Nullable NodeByteBudget nodeByteBudget) {
        this(settings, blockFactory, nodeByteBudget, null);
    }

    /**
     * Production root with an optional {@link ExternalByteCache} (e.g., an SSD/disk cache); when
     * non-null, {@link FooterByteCache} delegates raw footer bytes directly and admits zero bytes
     * into JVM heap while {@link ParsedFooterCache} stays active.
     */
    public ParquetFormatReader(
        Settings settings,
        BlockFactory blockFactory,
        @Nullable NodeByteBudget nodeByteBudget,
        @Nullable ExternalByteCache externalByteCache
    ) {
        this(
            blockFactory,
            FilterCompat.NOOP,
            null,
            null,
            false,
            true,
            null,
            Map.of(),
            Set.of(),
            null,
            FooterByteCache.fromSettings(settings, externalByteCache),
            ParsedFooterCache.fromSettings(settings, ParquetFormatReader::estimateParsedFooterWeightBytes),
            ParsedFooterCache.fromSettingsWithoutInsertionTracking(settings, ParquetFormatReader::estimateSplitRangeWeightBytes),
            nodeByteBudget == null ? ParquetIoWatermark.forHeap() : new ParquetIoWatermark(nodeByteBudget),
            PoolingHeapByteBufferAllocator.forHeap(),
            MAX_FOOTER_READ_BYTES,
            ExternalSourceSettings.SCHEMA_MAX_FIELDS.get(settings),
            ExternalSourceSettings.externalIoThreads(settings)
        );
    }

    /** Test convenience: default-sized caches, private to this reader, so tests get automatic isolation. */
    public ParquetFormatReader(BlockFactory blockFactory) {
        this(Settings.EMPTY, blockFactory);
    }

    // Test oracle: false selects the baseline iterator. Production uses the public ctor (optimized, see sharedReadPath).
    ParquetFormatReader(BlockFactory blockFactory, boolean optimizedReader) {
        this(
            blockFactory,
            FilterCompat.NOOP,
            null,
            null,
            false,
            optimizedReader,
            null,
            Map.of(),
            Set.of(),
            null,
            FooterByteCache.fromSettings(Settings.EMPTY),
            ParsedFooterCache.fromSettings(Settings.EMPTY, ParquetFormatReader::estimateParsedFooterWeightBytes),
            ParsedFooterCache.fromSettingsWithoutInsertionTracking(Settings.EMPTY, ParquetFormatReader::estimateSplitRangeWeightBytes),
            ParquetIoWatermark.forHeap(),
            PoolingHeapByteBufferAllocator.forHeap(),
            MAX_FOOTER_READ_BYTES,
            ExternalSourceSettings.DEFAULT_SCHEMA_MAX_FIELDS,
            ExternalSourceSettings.externalIoThreads(Settings.EMPTY)
        );
    }

    /**
     * Test constructor that lowers the sanity GET cap so tests can reject an oversized trailer
     * without allocating a production-sized declared footer.
     */
    ParquetFormatReader(BlockFactory blockFactory, int maxFooterReadBytes) {
        this(
            blockFactory,
            FilterCompat.NOOP,
            null,
            null,
            false,
            true,
            null,
            Map.of(),
            Set.of(),
            null,
            FooterByteCache.fromSettings(Settings.EMPTY),
            ParsedFooterCache.fromSettings(Settings.EMPTY, ParquetFormatReader::estimateParsedFooterWeightBytes),
            ParsedFooterCache.fromSettingsWithoutInsertionTracking(Settings.EMPTY, ParquetFormatReader::estimateSplitRangeWeightBytes),
            ParquetIoWatermark.forHeap(),
            PoolingHeapByteBufferAllocator.forHeap(),
            maxFooterReadBytes,
            ExternalSourceSettings.DEFAULT_SCHEMA_MAX_FIELDS,
            ExternalSourceSettings.externalIoThreads(Settings.EMPTY)
        );
    }

    /**
     * The node-shared footer caches and I/O watermark are always forwarded — never reallocated per
     * copy — so copies do not multiply their heap footprint.
     */
    private ParquetFormatReader(
        BlockFactory blockFactory,
        FilterCompat.Filter pushedFilter,
        ParquetPushedExpressions pushedExpressions,
        @Nullable ParquetPushedExpressions pruningExpressions,
        boolean forceBaselinePath,
        boolean optimizedReader,
        DynamicThreshold dynamicThreshold,
        Map<String, String> declaredDateFormats,
        Set<String> declaredTypeColumns,
        @Nullable ExpansionRequest expansion,
        FooterByteCache footerBytes,
        ParsedFooterCache<ParsedParquetFooter> parsedFooters,
        ParsedFooterCache<CachedSplitRanges> splitRanges,
        ParquetIoWatermark ioWatermark,
        PoolingHeapByteBufferAllocator heapBufferPool,
        int maxFooterReadBytes,
        int schemaMaxFields,
        int externalIoThreads
    ) {
        this(
            blockFactory,
            pushedFilter,
            pushedExpressions,
            pruningExpressions,
            forceBaselinePath,
            optimizedReader,
            dynamicThreshold,
            declaredDateFormats,
            declaredTypeColumns,
            expansion,
            footerBytes,
            parsedFooters,
            splitRanges,
            ioWatermark,
            heapBufferPool,
            maxFooterReadBytes,
            schemaMaxFields,
            externalIoThreads,
            false
        );
    }

    private ParquetFormatReader(
        BlockFactory blockFactory,
        FilterCompat.Filter pushedFilter,
        ParquetPushedExpressions pushedExpressions,
        @Nullable ParquetPushedExpressions pruningExpressions,
        boolean forceBaselinePath,
        boolean optimizedReader,
        DynamicThreshold dynamicThreshold,
        Map<String, String> declaredDateFormats,
        Set<String> declaredTypeColumns,
        @Nullable ExpansionRequest expansion,
        FooterByteCache footerBytes,
        ParsedFooterCache<ParsedParquetFooter> parsedFooters,
        ParsedFooterCache<CachedSplitRanges> splitRanges,
        ParquetIoWatermark ioWatermark,
        PoolingHeapByteBufferAllocator heapBufferPool,
        int maxFooterReadBytes,
        int schemaMaxFields,
        int externalIoThreads,
        boolean skipFilterLevelUsefulness
    ) {
        this.blockFactory = blockFactory;
        this.pushedFilter = pushedFilter;
        this.pushedExpressions = pushedExpressions;
        this.pruningExpressions = pruningExpressions;
        this.forceBaselinePath = forceBaselinePath;
        this.skipFilterLevelUsefulness = skipFilterLevelUsefulness;
        this.optimizedReader = optimizedReader;
        this.dynamicThreshold = dynamicThreshold;
        this.declaredDateFormats = declaredDateFormats;
        this.declaredTypeColumns = declaredTypeColumns;
        this.expansion = expansion;
        this.footerBytes = footerBytes;
        this.parsedFooters = parsedFooters;
        this.splitRanges = splitRanges;
        if (ioWatermark == null) {
            throw new IllegalArgumentException("ioWatermark");
        }
        this.ioWatermark = ioWatermark;
        if (heapBufferPool == null) {
            throw new IllegalArgumentException("heapBufferPool");
        }
        this.heapBufferPool = heapBufferPool;
        this.maxFooterReadBytes = maxFooterReadBytes;
        this.schemaMaxFields = schemaMaxFields;
        this.externalIoThreads = externalIoThreads;
    }

    /** The one per-dataset key Parquet claims. */
    static final String CONFIG_SCHEMA_MAX_FIELDS = "schema_max_fields";

    /** Keys recognised by {@link #withConfigTrackingConsumedKeys(Map)}. */
    static final Set<String> RECOGNIZED_KEYS = Set.of(CONFIG_SCHEMA_MAX_FIELDS);

    /**
     * Claims {@code schema_max_fields}. The key is part of the config identity, as it is for CSV, TSV and NDJSON, so
     * a cached entry built under one cap is not reused under another: a lowered cap must still refuse a wide file
     * that an earlier, higher cap admitted.
     */
    @Override
    public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
        if (config == null || config.isEmpty()) {
            return Configured.empty(this);
        }
        int newMaxFields = ExternalSourceSettings.parseDatasetSchemaMaxFields(
            config.get(CONFIG_SCHEMA_MAX_FIELDS),
            CONFIG_SCHEMA_MAX_FIELDS,
            schemaMaxFields
        );
        return Configured.fromKnownSubset(withSchemaMaxFields(newMaxFields), config, RECOGNIZED_KEYS);
    }

    /** Registration-time check of a dataset's {@code schema_max_fields}, with the same bounds as the query path. */
    static void validateConfig(Map<String, Object> config) {
        if (config == null || config.isEmpty()) {
            return;
        }
        ExternalSourceSettings.parseDatasetSchemaMaxFields(
            config.get(CONFIG_SCHEMA_MAX_FIELDS),
            CONFIG_SCHEMA_MAX_FIELDS,
            ExternalSourceSettings.DEFAULT_SCHEMA_MAX_FIELDS
        );
    }

    ParquetFormatReader withSchemaMaxFields(int maxFields) {
        if (maxFields == schemaMaxFields) {
            return this;
        }
        return new ParquetFormatReader(
            blockFactory,
            pushedFilter,
            pushedExpressions,
            pruningExpressions,
            forceBaselinePath,
            optimizedReader,
            dynamicThreshold,
            declaredDateFormats,
            declaredTypeColumns,
            expansion,
            footerBytes,
            parsedFooters,
            splitRanges,
            ioWatermark,
            heapBufferPool,
            maxFooterReadBytes,
            maxFields,
            externalIoThreads
        );
    }

    /**
     * A declared dataset names the columns it reads, so it is not capped by how many columns the file has, the same as
     * the text formats. The attribute list built from a wide footer is bounded by the breaker instead (see
     * {@link #convertParquetSchemaToAttributes}).
     */
    @Override
    public ParquetFormatReader withDeclaredProvenanceBinding(boolean declaredProvenanceBinding) {
        return declaredProvenanceBinding ? withSchemaMaxFields(Integer.MAX_VALUE) : this;
    }

    ParquetFormatReader copySharingCachesForTests() {
        return new ParquetFormatReader(
            blockFactory,
            pushedFilter,
            pushedExpressions,
            pruningExpressions,
            forceBaselinePath,
            optimizedReader,
            dynamicThreshold,
            declaredDateFormats,
            declaredTypeColumns,
            expansion,
            footerBytes,
            parsedFooters,
            splitRanges,
            ioWatermark,
            heapBufferPool,
            maxFooterReadBytes,
            schemaMaxFields,
            externalIoThreads
        );
    }

    /**
     * Test-only: today's null-mask preload (skip the usefulness visitor). Must be the last
     * wither applied — a later {@code with*} copy resets the flag to false.
     */
    ParquetFormatReader withSkipFilterLevelUsefulness() {
        if (skipFilterLevelUsefulness) {
            return this;
        }
        return new ParquetFormatReader(
            blockFactory,
            pushedFilter,
            pushedExpressions,
            pruningExpressions,
            forceBaselinePath,
            optimizedReader,
            dynamicThreshold,
            declaredDateFormats,
            declaredTypeColumns,
            expansion,
            footerBytes,
            parsedFooters,
            splitRanges,
            ioWatermark,
            heapBufferPool,
            maxFooterReadBytes,
            schemaMaxFields,
            externalIoThreads,
            true
        );
    }

    /**
     * Returns a reader that always uses the row-at-a-time {@code ColumnReader} path,
     * bypassing {@link PageColumnReader}. Package-private; intended for correctness
     * testing against the optimized path.
     */
    ParquetFormatReader withBaselinePath() {
        return new ParquetFormatReader(
            blockFactory,
            pushedFilter,
            pushedExpressions,
            pruningExpressions,
            true,
            optimizedReader,
            dynamicThreshold,
            declaredDateFormats,
            declaredTypeColumns,
            expansion,
            footerBytes,
            parsedFooters,
            splitRanges,
            ioWatermark,
            heapBufferPool,
            maxFooterReadBytes,
            schemaMaxFields,
            externalIoThreads
        );
    }

    @Override
    public ParquetFormatReader withPushedFilter(Object pushedFilter) {
        if (pushedFilter == null) {
            if (pushedExpressions == null && FilterCompat.isFilteringRequired(this.pushedFilter) == false) {
                return this;
            }
            return new ParquetFormatReader(
                blockFactory,
                FilterCompat.NOOP,
                null,
                pruningExpressions,
                forceBaselinePath,
                optimizedReader,
                dynamicThreshold,
                declaredDateFormats,
                declaredTypeColumns,
                expansion,
                footerBytes,
                parsedFooters,
                splitRanges,
                ioWatermark,
                heapBufferPool,
                maxFooterReadBytes,
                schemaMaxFields,
                externalIoThreads
            );
        }
        if (pushedFilter instanceof FilterCompat.Filter filter) {
            return new ParquetFormatReader(
                blockFactory,
                filter,
                null,
                pruningExpressions,
                forceBaselinePath,
                optimizedReader,
                dynamicThreshold,
                declaredDateFormats,
                declaredTypeColumns,
                expansion,
                footerBytes,
                parsedFooters,
                splitRanges,
                ioWatermark,
                heapBufferPool,
                maxFooterReadBytes,
                schemaMaxFields,
                externalIoThreads
            );
        }
        if (pushedFilter instanceof ParquetPushedExpressions exprs) {
            return new ParquetFormatReader(
                blockFactory,
                FilterCompat.NOOP,
                exprs,
                pruningExpressions,
                forceBaselinePath,
                optimizedReader,
                dynamicThreshold,
                declaredDateFormats,
                declaredTypeColumns,
                expansion,
                footerBytes,
                parsedFooters,
                splitRanges,
                ioWatermark,
                heapBufferPool,
                maxFooterReadBytes,
                schemaMaxFields,
                externalIoThreads
            );
        }
        return this;
    }

    @Override
    public ParquetFormatReader withPruningConditions(List<Expression> pruningConditions) {
        List<Expression> converted = pruningConditions == null
            ? List.of()
            : pruningConditions.stream().map(PushdownLiteralConversion::rewrite).filter(ParquetFilterPushdownSupport::canConvert).toList();
        ParquetPushedExpressions resolved = converted.isEmpty() ? null : new ParquetPushedExpressions(converted);
        if (resolved == null && this.pruningExpressions == null) {
            return this;
        }
        return new ParquetFormatReader(
            blockFactory,
            pushedFilter,
            pushedExpressions,
            resolved,
            forceBaselinePath,
            optimizedReader,
            dynamicThreshold,
            declaredDateFormats,
            declaredTypeColumns,
            expansion,
            footerBytes,
            parsedFooters,
            splitRanges,
            ioWatermark,
            heapBufferPool,
            maxFooterReadBytes,
            schemaMaxFields,
            externalIoThreads
        );
    }

    @Override
    public FormatReader withDynamicThreshold(DynamicThreshold threshold) {
        return new ParquetFormatReader(
            blockFactory,
            pushedFilter,
            pushedExpressions,
            pruningExpressions,
            forceBaselinePath,
            optimizedReader,
            threshold,
            declaredDateFormats,
            declaredTypeColumns,
            expansion,
            footerBytes,
            parsedFooters,
            splitRanges,
            ioWatermark,
            heapBufferPool,
            maxFooterReadBytes,
            schemaMaxFields,
            externalIoThreads
        );
    }

    /**
     * Declared per-column date parse patterns, keyed by physical (file) column name. Consumed by the
     * string&rarr;datetime declared coercion ({@code DeclaredTypeCoercions}): a BINARY string column whose planner
     * attribute is {@code datetime} parses each value with this pattern (ISO default when absent). Unlike the text
     * formats — where a declared format re-routes an existing text parse — parquet only ever consults this map for
     * coerced string columns; native temporal columns carry their own unit and never text-parse.
     */
    @Override
    public FormatReader withDeclaredDateFormats(Map<String, String> physicalNameToPattern) {
        if (physicalNameToPattern == null || physicalNameToPattern.isEmpty()) {
            return this;
        }
        return new ParquetFormatReader(
            blockFactory,
            pushedFilter,
            pushedExpressions,
            pruningExpressions,
            forceBaselinePath,
            optimizedReader,
            dynamicThreshold,
            Map.copyOf(physicalNameToPattern),
            declaredTypeColumns,
            expansion,
            footerBytes,
            parsedFooters,
            splitRanges,
            ioWatermark,
            heapBufferPool,
            maxFooterReadBytes,
            schemaMaxFields,
            externalIoThreads
        );
    }

    /**
     * The physical names of declared-type columns — the ones whose target type came from an explicit declaration and are
     * therefore licensed to coerce (including narrow) toward it. {@link #validatePlannerTypesAgainstFile} keys its
     * whole-column incompatibility null-fill on this set: a declared column keeps the {@code DeclaredTypeCoercions}
     * escape (so a declared {@code integer} over an {@code int64} file narrows per value, null on overflow), while an
     * inferred column null-fills whenever the file type is not widening-compatible (a {@code first_file_wins} cross-file
     * clash must widen-or-null, never downcast).
     */
    @Override
    public FormatReader withDeclaredTypeColumns(Set<String> physicalDeclaredColumns) {
        if (physicalDeclaredColumns == null || physicalDeclaredColumns.isEmpty()) {
            return this;
        }
        return new ParquetFormatReader(
            blockFactory,
            pushedFilter,
            pushedExpressions,
            pruningExpressions,
            forceBaselinePath,
            optimizedReader,
            dynamicThreshold,
            declaredDateFormats,
            Set.copyOf(physicalDeclaredColumns),
            expansion,
            footerBytes,
            parsedFooters,
            splitRanges,
            ioWatermark,
            heapBufferPool,
            maxFooterReadBytes,
            schemaMaxFields,
            externalIoThreads
        );
    }

    /**
     * Only the optimized iterator expands; a read that would use the baseline one is refused. So is a read with a pushed
     * filter or a sort's threshold on the list or a name below it, and one whose projection names the list or a field of its
     * element that is not among the children to read.
     */
    @Override
    public ParquetFormatReader withExpansion(List<DatasetField> columns) {
        if (columns.isEmpty() && expansion == null) {
            return this;
        }
        if (columns.size() > 1) {
            List<String> names = columns.stream().map(DatasetField::name).toList();
            throw new IllegalArgumentException("cannot expand [" + String.join(", ", names) + "]: only one column can be expanded");
        }
        return new ParquetFormatReader(
            blockFactory,
            pushedFilter,
            pushedExpressions,
            pruningExpressions,
            forceBaselinePath,
            optimizedReader,
            dynamicThreshold,
            declaredDateFormats,
            declaredTypeColumns,
            columns.isEmpty() ? null : ExpansionRequest.of(columns.getFirst()),
            footerBytes,
            parsedFooters,
            splitRanges,
            ioWatermark,
            heapBufferPool,
            maxFooterReadBytes,
            schemaMaxFields,
            externalIoThreads
        );
    }

    /** Whether {@code column} is the expanded list or one of its children, which only an expanding read can produce. */
    boolean isExpanded(String column) {
        return expansion != null && expansion.produces(column);
    }

    /** Whether {@code column} is the expanded list or a name below it, which nothing but the expanding read can answer for. */
    boolean isInExpandedList(String column) {
        return expansion != null && expansion.covers(column);
    }

    @Override
    public ParquetFormatReader withBlockFactory(@Nullable BlockFactory factory) {
        if (factory == null || factory == blockFactory) {
            return this;
        }
        // Footer caches, I/O watermark, and the heap buffer pool stay the node instances.
        return new ParquetFormatReader(
            factory,
            pushedFilter,
            pushedExpressions,
            pruningExpressions,
            forceBaselinePath,
            optimizedReader,
            dynamicThreshold,
            declaredDateFormats,
            declaredTypeColumns,
            expansion,
            footerBytes,
            parsedFooters,
            splitRanges,
            ioWatermark,
            heapBufferPool,
            maxFooterReadBytes,
            schemaMaxFields,
            externalIoThreads
        );
    }

    /**
     * Test-only: share a watermark across readers so node-wide admission can be asserted with a
     * tiny limit. Production readers keep the heap-derived instance from the root constructor.
     */
    ParquetFormatReader withIoWatermark(ParquetIoWatermark watermark) {
        return new ParquetFormatReader(
            blockFactory,
            pushedFilter,
            pushedExpressions,
            pruningExpressions,
            forceBaselinePath,
            optimizedReader,
            dynamicThreshold,
            declaredDateFormats,
            declaredTypeColumns,
            expansion,
            footerBytes,
            parsedFooters,
            splitRanges,
            watermark,
            heapBufferPool,
            maxFooterReadBytes,
            schemaMaxFields,
            externalIoThreads
        );
    }

    ParquetIoWatermark ioWatermark() {
        return ioWatermark;
    }

    /**
     * Test-only: share a heap-buffer pool across readers so reuse and cap can be asserted with a
     * tiny limit. Production readers keep the heap-derived instance from the root constructor.
     */
    ParquetFormatReader withHeapBufferPool(PoolingHeapByteBufferAllocator pool) {
        return new ParquetFormatReader(
            blockFactory,
            pushedFilter,
            pushedExpressions,
            pruningExpressions,
            forceBaselinePath,
            optimizedReader,
            dynamicThreshold,
            declaredDateFormats,
            declaredTypeColumns,
            expansion,
            footerBytes,
            parsedFooters,
            splitRanges,
            ioWatermark,
            pool,
            maxFooterReadBytes,
            schemaMaxFields,
            externalIoThreads
        );
    }

    PoolingHeapByteBufferAllocator heapBufferPool() {
        return heapBufferPool;
    }

    @Override
    public FilterPushdownSupport filterPushdownSupport() {
        return new ParquetFilterPushdownSupport();
    }

    /**
     * Parquet drops rows under a pushed filter. A pushed {@link ParquetPushedExpressions} turns on late
     * materialization in {@link OptimizedParquetColumnIterator}, whose paths emit pages without going through
     * {@code ColumnarRowDropHelper#filterBlocks}. Instead, under {@code skip_row} every column whose read can
     * report a failed row is decoded in phase 1, over the whole batch, and the failed rows are cleared from the
     * survivor mask before anything is compacted (see {@code OptimizedParquetColumnIterator#classifyPredicateColumns}).
     * The baseline iterator drops rows on its own record-filter path.
     */
    @Override
    public boolean dropsRowsUnderPushedFilter() {
        return true;
    }

    /**
     * Coercion-failure leniency for one read: {@code fail_fast} is strict — a per-value coercion
     * failure must propagate, which the coercion sinks express as a {@code null}
     * {@link SkipWarnings}. Every other mode ({@code skip_row} and {@code null_field}) allows the
     * read to continue: {@code skip_row} accumulates per-batch failed positions via
     * {@link org.elasticsearch.xpack.esql.datasources.spi.ColumnarRowDropHelper} and drops the
     * whole row at emit; {@code null_field} nulls the cell and warns.
     */
    private ErrorPolicy resolveErrorPolicy(@Nullable ErrorPolicy contextPolicy) {
        return contextPolicy != null ? contextPolicy : defaultErrorPolicy();
    }

    @Override
    public FormatReadCounters newReadCounters() {
        return new ParquetReaderCounters();
    }

    /** Returns {@link StorageObject#length()} when callable, otherwise 0 (length is best-effort). */
    private static long sizeOrZero(StorageObject object) {
        try {
            return Math.max(0L, object.length());
        } catch (Exception e) {
            return 0L;
        }
    }

    /**
     * Records per-column materialization mode (eager/late) for each projected, non-NULL column.
     */
    private void recordPerColumnMaterialization(
        List<DatasetField> projectedAttributes,
        boolean useOptimized,
        @Nullable ParquetReaderCounters counters
    ) {
        if (counters == null) {
            return;
        }
        Set<String> predicateNames = pushedExpressions != null ? pushedExpressions.lateMaterializationColumnNames() : Set.of();
        boolean lateActive = useOptimized && pushedExpressions != null;
        for (DatasetField attr : projectedAttributes) {
            if (attr.dataType() == DataType.NULL || attr.dataType() == DataType.UNSUPPORTED) {
                continue;
            }
            // A column is late-materialized when the late-mat path is active and the column is NOT
            // a predicate column (predicate columns are read eagerly to drive row narrowing first).
            String mode = lateActive && predicateNames.contains(attr.name()) == false
                ? PerColumnStatus.MATERIALIZATION_LATE
                : PerColumnStatus.MATERIALIZATION_EAGER;
            counters.perColumn(attr.name()).setMaterialization(mode);
        }
    }

    /**
     * Creates a {@link PlainParquetReadOptions.Builder} initialized with an allocator backed by the
     * block factory's circuit breaker. Uses the Hadoop-free builder that bypasses
     * {@link ParquetReadOptions.Builder}'s unconditional loading of {@code ParquetInputFormat}
     * (which extends Hadoop's {@code FileInputFormat}) and {@code HadoopCodecs}.
     */
    // Package-private so ParquetFormatReaderTests can pin the allocator wiring: a heap-backed
    // delegate is a correctness property here, not a preference (see the comment below).
    PlainParquetReadOptions.Builder readOptionsBuilder() {
        // parquet-mr defaults useColumnIndexFilter=true (since 1.12.0), so when a FilterPredicate
        // is set via withRecordFilter, page-index filtering (ColumnIndex/OffsetIndex) is automatically
        // active in addition to row-group level statistics, dictionary, and bloom filter checks.
        // Footer prefetch and parquet-mr allocations can complete on generic/HTTP threads.
        // Unwrap a LocalCircuitBreaker here so the allocator stays a pass-through.
        //
        // Keep the delegate heap-backed. parquet-mr's DirectByteBufferAllocator.release() is empty, so a
        // direct delegate returns the breaker charge but leaves the memory to a Cleaner -- reclamation
        // becomes a function of GC frequency, which a large heap starves. Nothing reads these buffers
        // natively either: they are footers and dictionary-page copies, both copied to the heap next step.
        // The heap delegate is a node-wide capped pool so sequential file opens reuse arrays instead of
        // leaving a file-count-scaled trail of dead byte[] for the parent breaker.
        var breaker = LocalCircuitBreaker.forAsyncIo(blockFactory.breaker());
        var allocator = new CircuitBreakerByteBufferAllocator(heapBufferPool, breaker);
        return PlainParquetReadOptions.builder(codecFactory).withAllocator(allocator);
    }

    /**
     * Opens a Parquet reader. I/O is routed through {@link ParquetReadFailures#wrap} so a closed
     * storage client stays {@code ExternalUnavailableException} (503) rather than becoming an IAE.
     * parquet-mr {@link RuntimeException}s (corrupt footer/magic) become {@link IllegalArgumentException}
     * so invalid files stay HTTP 400; {@link CircuitBreakingException} and other
     * {@link ElasticsearchException}s pass through.
     */
    private static ParquetFileReader openParquetFile(
        StorageObject object,
        InputFile inputFile,
        ParquetReadOptions options,
        ParquetMetadata cachedFooter
    ) throws IOException {
        try {
            return ParquetFileReader.open(inputFile, cachedFooter, options, inputFile.newStream());
        } catch (IOException e) {
            throw ParquetReadFailures.wrap(e, "Could not read the Parquet file");
        } catch (RuntimeException e) {
            throw rethrowStructuralFooterFailure(e);
        }
    }

    /**
     * Opens a Parquet reader using the shared {@link #parsedFooters} cache so that the Thrift
     * footer deserialization runs at most once per {@code (path, length, version)} key. On a cache miss the
     * loader parses the full footer (no range filter) so the cached {@link ParquetMetadata} remains
     * usable for any subsequent split of the same file; the per-call read options are then applied
     * when opening the reader against the cached metadata.
     * <p>
     * Range-restricted reads should call this with the loader-time options unrestricted but the
     * open-time options range-restricted; see {@code readRange} for an example.
     *
     * @param object the storage object — used only for error reporting
     * @param adapter the storage adapter that owns the byte-level cache key
     * @param options open-time read options (may include {@code withRange} / {@code withRecordFilter})
     */
    private ParquetFileReader openParquetFileCached(StorageObject object, ParquetStorageObjectAdapter adapter, ParquetReadOptions options)
        throws IOException {
        return openParquetFileCached(object, adapter, options, null);
    }

    private ParquetFileReader openParquetFileCached(
        StorageObject object,
        ParquetStorageObjectAdapter adapter,
        ParquetReadOptions options,
        @Nullable ParquetReaderCounters counters
    ) throws IOException {
        return openParquetFile(object, adapter, options, loadFooter(object, adapter, counters).metadata());
    }

    /**
     * Loads the parsed Parquet footer for {@code adapter} via the shared {@link #parsedFooters}
     * cache, parsing on a cache miss. The loader explicitly uses unranged read options so the
     * cached value is the full file footer (all row groups) and can be reused across split readers.
     *
     * <p>This method is intentionally non-static: the loader lambda calls {@link #readOptionsBuilder()},
     * which wires in this instance's {@link CircuitBreakerByteBufferAllocator}. Under cache miss,
     * the parse is therefore charged to whichever reader instance won the load race. In practice
     * all ESQL Parquet readers share a parent {@link org.elasticsearch.compute.data.BlockFactory}
     * breaker, so the breaker that wins is equivalent to any other; the cached
     * {@link ParquetMetadata} itself is independent of the allocator. If breakers ever become
     * per-query, the parse-time allocation accounting would need to move off of this instance's
     * builder.
     */
    private ParsedParquetFooter loadFooter(StorageObject object, ParquetStorageObjectAdapter adapter) throws IOException {
        return loadFooter(object, adapter, null);
    }

    private ParsedParquetFooter loadFooter(
        StorageObject object,
        ParquetStorageObjectAdapter adapter,
        @Nullable ParquetReaderCounters counters
    ) throws IOException {
        // The loader runs only on a cache miss, so the flag distinguishes hit from miss.
        boolean[] missed = { false };
        try {
            ParsedParquetFooter footer;
            if (adapter.cacheKey() == null) {
                // An unversioned object has no key to cache under, so its footer is always read from storage.
                missed[0] = true;
                footer = readUncachedFooter(object, adapter);
            } else {
                footer = parsedFooters.getOrLoad(adapter.cacheKey(), key -> {
                    missed[0] = true;
                    return readFooterFromStorage(object, adapter);
                });
            }
            if (counters != null) {
                counters.recordFooterCache(missed[0] == false);
            }
            return footer;
        } catch (ExecutionException e) {
            // rethrowStructural handles Error/IOException/CircuitBreakingException/
            // ElasticsearchException; any other cause (typically a plain RuntimeException from
            // parquet-mr signalling a malformed file) is returned here so we can apply the
            // parquet-specific wrapping that the prior in-line readFooter path used. The returned
            // throwable is never an Error (already rethrown) so the Exception cast is safe.
            // Callers see the same exception shapes regardless of who won the load race.
            Throwable cause = ParsedFooterCache.rethrowStructural(e);
            if (cause instanceof InvalidFooterException invalid) {
                // Already worded as an invalid file; wrapping it again would repeat the prefix.
                throw invalid.invalid;
            }
            throw newInvalidParquetFileException((Exception) cause);
        }
    }

    /**
     * Locked to parquet-java's private {@code ParquetFileReader.readFooter} trailer walk, the pin in
     * {@code versions.parquet}. Re-check MAGIC, the footer-length trailer, and encryption when that pin
     * changes: a drift 400s a good file or drops the exactness flags this walk keeps and parquet-java
     * discards. Malformed-file messages stay those of parquet-mr.
     */
    private static ParsedParquetFooter readFooterKeepingExactness(
        InputFile inputFile,
        ParquetReadOptions options,
        SeekableInputStream stream
    ) throws IOException {
        long fileLen = inputFile.getLength();
        String file = inputFile.toString();
        int footerLengthSize = 4;
        int magicLen = ParquetFileWriter.MAGIC.length;
        if (fileLen < (long) magicLen + footerLengthSize + magicLen) {
            throw new RuntimeException(file + " is not a Parquet file (length is too low: " + fileLen + ")");
        }
        byte[] magic = new byte[magicLen];
        long footerIndexPos = fileLen - magicLen - footerLengthSize;
        stream.seek(footerIndexPos);
        long footerLenUnsigned = BytesUtils.readIntLittleEndian(stream) & 0xFFFFFFFFL;
        if (footerLenUnsigned > Integer.MAX_VALUE) {
            throw new RuntimeException("footer is too large: " + footerLenUnsigned + "to be read");
        }
        int footerLen = (int) footerLenUnsigned;
        stream.readFully(magic);
        final boolean encrypted;
        if (Arrays.equals(ParquetFileWriter.MAGIC, magic)) {
            encrypted = false;
        } else if (Arrays.equals(ParquetFileWriter.EFMAGIC, magic)) {
            encrypted = true;
        } else {
            throw new RuntimeException(file + " is not a Parquet file. Expected magic number at tail, but found " + Arrays.toString(magic));
        }
        long footerStart = footerIndexPos - footerLen;
        if (footerStart < magicLen || footerStart >= footerIndexPos) {
            throw new RuntimeException("corrupted file: the footer index is not within the file: " + footerStart);
        }
        FileDecryptionProperties decryption = options.getDecryptionProperties();
        InternalFileDecryptor decryptor = decryption == null ? null : new InternalFileDecryptor(decryption);
        if (encrypted && decryptor == null) {
            throw new ParquetCryptoRuntimeException("Trying to read file with encrypted footer. No keys available");
        }
        ByteBuffer allocatedFooterBuffer = null;
        final ByteBuffer footerView;
        if (inputFile instanceof TailBackedInputFile tailFile
            && footerLen + (long) PARQUET_TRAILER_BYTES > ParquetStorageObjectAdapter.DEFAULT_WINDOW_SIZE) {
            footerView = tailFile.footerView(footerStart, footerLen);
        } else {
            stream.seek(footerStart);
            allocatedFooterBuffer = options.getAllocator().allocate(footerLen);
            try {
                stream.readFully(allocatedFooterBuffer);
            } catch (Throwable t) {
                options.getAllocator().release(allocatedFooterBuffer);
                throw t;
            }
            allocatedFooterBuffer.flip();
            footerView = allocatedFooterBuffer;
        }
        try {
            ByteBufferInputStream in = ByteBufferInputStream.wrap(footerView);
            ParsedParquetFooter.ExactnessCapturingConverter converter = new ParsedParquetFooter.ExactnessCapturingConverter(options);
            ParquetMetadata metadata;
            if (encrypted == false) {
                metadata = converter.readParquetMetadata(in, options.getMetadataFilter(), decryptor, false, footerLen);
            } else {
                FileCryptoMetaData crypto = Util.readFileCryptoMetaData(in);
                decryptor.setFileCryptoMetaData(crypto.getEncryption_algorithm(), true, crypto.getKey_metadata());
                metadata = converter.readParquetMetadata(in, options.getMetadataFilter(), decryptor, true, 0);
            }
            return new ParsedParquetFooter(metadata, converter.exactness(), footerStart);
        } finally {
            if (allocatedFooterBuffer != null) {
                options.getAllocator().release(allocatedFooterBuffer);
            }
        }
    }

    /**
     * Reads and parses the footer of {@code object} from storage, for a cache miss or an unversioned
     * object. Always parses the full footer (no range filter) so the cached entry is reusable by any
     * split. ParquetFileReader.open with a range only retains blocks whose midpoint falls in the
     * range, which would make getFooter() unusable for other splits.
     *
     * <p>Consults {@link #footerBytes} first (when {@code adapter} has a key covering the whole file);
     * on a miss, reads {@code [0, length)} directly when {@code length <= SYNC_WHOLE_FILE_FOOTER_MAX_BYTES}
     * (storing the whole file in {@link #footerBytes} when {@code length <= FOOTER_TAIL_PREFETCH_BYTES},
     * matching {@code wholeFileIsFooter}, or only the exact trailing {@code footer + 8} slice when
     * {@code length > FOOTER_TAIL_PREFETCH_BYTES}), or otherwise reads {@link #FOOTER_TAIL_PREFETCH_BYTES}
     * from EOF (with a second exact read only when {@code footer + 8 > tail}) and stores the read
     * bytes (or the exact {@code footer + 8} slice when the tail exceeds {@link FooterByteCache#maxEntryBytes()}
     * or {@link #tailOverBudget} and the exact footer fits) via {@link FooterByteCache#put}. Direct reads allocate through
     * {@link ParquetIoWatermark#bufferFactory} so both the request breaker (with G1 region rounding)
     * and the node-wide {@link #ioWatermark} hold and release the buffer across read and parse. A
     * parsed hit reads nothing either way, so it never renews the byte entry; for a small object
     * the optimized scan re-seeds it ({@link ParquetStorageObjectAdapter#refillWholeFileFooter}).
     */
    private ParsedParquetFooter readFooterFromStorage(StorageObject object, ParquetStorageObjectAdapter adapter) throws IOException {
        long length = adapter.getLength();
        if (length < PARQUET_TRAILER_BYTES) {
            return parseFooterForSync(object, length, new byte[0]);
        }
        FooterByteCache.Key cacheKey = adapter.cacheKey();
        boolean cacheable = cacheKey != null && length == cacheKey.fileLength();

        byte[] cached = cacheable ? footerBytes.get(cacheKey) : null;
        boolean fromCache = cached != null && cached.length >= PARQUET_TRAILER_BYTES;
        boolean wholeFileRead = length <= SYNC_WHOLE_FILE_FOOTER_MAX_BYTES;
        int tailLen = wholeFileRead ? (int) length : (int) Math.min(FOOTER_TAIL_PREFETCH_BYTES, length);

        final long footerRegion;
        try (DirectReadBuffer tailBuffer = fromCache ? null : readTailDirect(object, length - tailLen, tailLen)) {
            byte[] availableTail = tailBuffer != null ? tailBuffer.buffer().array() : cached;
            int footerLength = footerLengthFromTrailer(ByteBuffer.wrap(availableTail));
            footerRegion = (long) footerLength + PARQUET_TRAILER_BYTES;
            if (footerLength <= 0 || footerRegion > length) {
                return parseFooterForSync(object, length, availableTail);
            }
            if (footerRegion > maxFooterReadBytes) {
                throw new InvalidFooterException(footerOverReadCap(footerLength));
            }
            if (footerRegion <= availableTail.length) {
                ParsedParquetFooter parsed = parseFooterForSync(object, length, availableTail);
                if (cacheable && fromCache == false) {
                    boolean exactSliceOnly = length > FOOTER_TAIL_PREFETCH_BYTES && (wholeFileRead || tailOverBudget(availableTail.length));
                    putFooterBytes(cacheKey, availableTail, (int) footerRegion, exactSliceOnly);
                }
                return parsed;
            }
        }
        return readExactAndParseFooter(object, length, cacheKey, cacheable, (int) footerRegion);
    }

    /**
     * Whether a {@code tailLen} EOF tail no longer fits the free {@link #footerBytes} budget. The tail
     * also serves page-index reads (e.g. a LIMIT's OffsetIndex) without a GET, but is ~10x a typical
     * footer: under pressure, keeping tails evicts footers that warm loads would otherwise GET again.
     */
    private boolean tailOverBudget(int tailLen) {
        long max = footerBytes.maxWeightBytes();
        return max > 0 && footerBytes.weightBytes() + tailLen > max;
    }

    /** The trailing {@code footer + 8} bytes of a parsed tail, or the tail itself if it holds nothing more. */
    private static byte[] footerSlice(byte[] tail) {
        long region = (long) footerLengthFromTrailer(ByteBuffer.wrap(tail)) + PARQUET_TRAILER_BYTES;
        return region > PARQUET_TRAILER_BYTES && region < tail.length
            ? Arrays.copyOfRange(tail, tail.length - (int) region, tail.length)
            : tail;
    }

    private void putFooterBytes(FooterByteCache.Key cacheKey, byte[] availableTail, int exactLen, boolean exactSliceOnly) {
        long maxEntry = footerBytes.maxEntryBytes();
        if (exactSliceOnly == false && availableTail.length <= maxEntry) {
            footerBytes.put(cacheKey, availableTail);
        } else if (exactLen <= maxEntry) {
            footerBytes.put(cacheKey, Arrays.copyOfRange(availableTail, availableTail.length - exactLen, availableTail.length));
        } else {
            footerBytes.recordBytesFromSource(cacheKey, exactLen);
        }
    }

    private ParsedParquetFooter readExactAndParseFooter(
        StorageObject object,
        long length,
        @Nullable FooterByteCache.Key cacheKey,
        boolean cacheable,
        int exactLen
    ) throws IOException {
        try (DirectReadBuffer exactBuffer = readTailDirect(object, length - exactLen, exactLen)) {
            byte[] exactBytes = exactBuffer.buffer().array();
            ParsedParquetFooter parsed = parseFooterForSync(object, length, exactBytes);
            if (cacheable) {
                footerBytes.put(cacheKey, exactBytes);
            }
            return parsed;
        }
    }

    private ParsedParquetFooter parseFooterForSync(StorageObject object, long length, byte[] tailBytes) throws IOException {
        try {
            return parseFooterFromTail(object, length, tailBytes);
        } catch (IllegalArgumentException e) {
            throw new InvalidFooterException(e);
        }
    }

    private DirectReadBuffer readTailDirect(StorageObject object, long position, int toRead) throws IOException {
        DirectBufferFactory factory = ParquetIoWatermark.bufferFactory(blockFactory.breaker(), ioWatermark);
        DirectReadBuffer tailBuffer = factory.allocateWritableWindow(toRead);
        boolean transferred = false;
        try {
            ByteBuffer bb = tailBuffer.buffer();
            if (bb.hasArray() == false || bb.arrayOffset() != 0 || bb.array().length != toRead) {
                throw new IllegalStateException("Expected heap byte[] buffer of length [" + toRead + "]");
            }
            byte[] buf = bb.array();
            try (InputStream in = object.newStream(position, toRead)) {
                int totalRead = 0;
                while (totalRead < toRead) {
                    int chunk = Math.min(256 * 1024, toRead - totalRead);
                    int n = in.read(buf, totalRead, chunk);
                    if (n < 0) {
                        break;
                    }
                    if (n == 0 && chunk > 0) {
                        throw new IOException("InputStream.read returned 0 while " + chunk + " bytes were requested");
                    }
                    totalRead += n;
                }
                if (totalRead != toRead) {
                    throw new IOException(
                        "Unexpected end of stream while reading ["
                            + toRead
                            + "] bytes at position ["
                            + position
                            + "]: read ["
                            + totalRead
                            + "]"
                    );
                }
            }
            transferred = true;
            return tailBuffer;
        } finally {
            if (transferred == false) {
                tailBuffer.close();
            }
        }
    }

    /**
     * The uncached counterpart of {@link ParsedFooterCache#getOrLoad}. Failures are wrapped in an
     * {@link ExecutionException} so the caller maps them exactly as it maps a failed cache load.
     */
    private ParsedParquetFooter readUncachedFooter(StorageObject object, ParquetStorageObjectAdapter adapter) throws ExecutionException {
        try {
            return readFooterFromStorage(object, adapter);
        } catch (IOException | RuntimeException e) {
            throw new ExecutionException(e);
        }
    }

    /** Carries a {@link #declaredFooterError} out of the footer cache loader unwrapped. */
    private static final class InvalidFooterException extends RuntimeException {
        private final IllegalArgumentException invalid;

        InvalidFooterException(IllegalArgumentException invalid) {
            super(invalid);
            this.invalid = invalid;
        }
    }

    /**
     * Filters a cached footer's row groups to only those whose midpoint falls within [rangeStart, rangeEnd).
     * This mirrors parquet-mr's split assignment logic (see {@code ParquetInputFormat.getRowGroupInfo})
     * which is applied during footer parsing but skipped when using a pre-parsed {@link ParquetMetadata}.
     */
    private static ParquetMetadata filterBlocksByRange(ParquetMetadata metadata, long rangeStart, long rangeEnd) {
        List<BlockMetaData> filtered = new ArrayList<>();
        for (BlockMetaData block : metadata.getBlocks()) {
            long midpoint = block.getStartingPos() + block.getCompressedSize() / 2;
            if (midpoint >= rangeStart && midpoint < rangeEnd) {
                filtered.add(block);
            }
        }
        return new ParquetMetadata(metadata.getFileMetaData(), filtered);
    }

    /**
     * Computes file-global first-row offsets for every block whose midpoint falls in the supplied
     * range, indexed by the position of that block in the range-relative iteration order. The result
     * is what the deferred-extraction iterator hands to {@link OptimizedParquetColumnIterator} so
     * each emitted {@code _rowPosition} stays anchored to the FILE's prefix sum even when the
     * iterator only sees a subset of row groups. Index {@code length} holds the total file row
     * count, so the iterator can validate its own emit ranges if it ever needs to.
     */
    private static long[] computeRangeBlockFileGlobalOffsets(ParquetMetadata fullFooter, long rangeStart, long rangeEnd) {
        List<BlockMetaData> allBlocks = fullFooter.getBlocks();
        List<Long> ranged = new ArrayList<>();
        long sum = 0L;
        for (BlockMetaData block : allBlocks) {
            long midpoint = block.getStartingPos() + block.getCompressedSize() / 2;
            if (midpoint >= rangeStart && midpoint < rangeEnd) {
                ranged.add(sum);
            }
            sum += block.getRowCount();
        }
        long[] offsets = new long[ranged.size() + 1];
        for (int i = 0; i < ranged.size(); i++) {
            offsets[i] = ranged.get(i);
        }
        offsets[ranged.size()] = sum;
        return offsets;
    }

    /**
     * The refusal for a schema over {@code maxFields}. Below the ceiling the user can raise the cap; at the ceiling
     * raising it is rejected too. Declaring the dataset's columns does not help either: the planner still reads a declared
     * dataset's footer to check the declared types, at this ceiling. So say the file is wider than any Parquet schema the
     * reader supports instead.
     */
    static String schemaWidthMessage(int maxFields) {
        if (maxFields >= ExternalSourceSettings.MAX_SCHEMA_MAX_FIELDS) {
            return "Parquet schema has more than ["
                + maxFields
                + "] fields, the most ["
                + CONFIG_SCHEMA_MAX_FIELDS
                + "] allows; the file is wider than any Parquet schema that can be read, even when the dataset declares its columns";
        }
        return "Parquet schema has more than ["
            + maxFields
            + "] fields; raise [esql.external.schema_max_fields] or the dataset's ["
            + CONFIG_SCHEMA_MAX_FIELDS
            + "] to read a wider schema";
    }

    private static IllegalArgumentException newInvalidParquetFileException(Exception e) {
        String detail = e.getMessage();
        if (detail == null || detail.isEmpty()) {
            detail = e.getClass().getSimpleName();
        }
        return new IllegalArgumentException("Could not read the Parquet file: " + detail, e);
    }

    /**
     * parquet-mr signals a malformed file as a generic {@link RuntimeException}. Circuit-breaker
     * trips and other {@link ElasticsearchException}s must stay unwrapped so they remain HTTP 429
     * (or their own status) rather than becoming an invalid-file 400.
     */
    private static RuntimeException rethrowStructuralFooterFailure(RuntimeException e) {
        if (e instanceof CircuitBreakingException || e instanceof ElasticsearchException) {
            return e;
        }
        return newInvalidParquetFileException(e);
    }

    private static IllegalArgumentException invalidParquet(String detail) {
        return new IllegalArgumentException("Could not read the Parquet file: " + detail);
    }

    @Override
    public SourceMetadata metadata(StorageObject object) throws IOException {
        ParquetStorageObjectAdapter parquetInputFile = new ParquetStorageObjectAdapter(
            object,
            footerBytes,
            blockFactory.breaker(),
            ioWatermark
        );
        return buildFooterMetadata(object, loadFooter(object, parquetInputFile));
    }

    /**
     * Builds the {@link SourceMetadata} (schema + statistics) from an already-parsed Parquet
     * {@link ParquetMetadata}. Shared by the synchronous {@link #metadata(StorageObject)} and the
     * async {@link #metadataAsync} parse-from-buffer path so both produce identical results from the
     * same footer, independent of how the footer bytes were obtained.
     */
    private SourceMetadata buildFooterMetadata(StorageObject object, ParsedParquetFooter parsed) {
        ParquetMetadata footer = parsed.metadata();
        MessageType parquetSchema = footer.getFileMetaData().getSchema();
        validateFooterIntegrity(parquetSchema, footer.getBlocks());
        List<DatasetField> schema = convertParquetSchemaToAttributes(parquetSchema);
        SourceStatistics statistics = extractStatistics(footer.getBlocks(), schema, parquetSchema, parsed.exactness());
        Set<String> multivaluedColumns = collectMultivaluedColumns(parquetSchema, schema);
        Map<String, Object> sourceMetadata = SourceStatisticsSerializer.stampMultivaluedColumns(Map.of(), multivaluedColumns);
        return new SimpleSourceMetadata(schema, formatName(), object.path().toString(), statistics, null, sourceMetadata, null);
    }

    /**
     * Async metadata resolution: {@link #loadFooterAsync} obtains footer bytes only via
     * {@link StorageObject#readBytesAsync} (or {@link #footerBytes}), then runs the CPU-only
     * parse on {@code executor}. The executor is released across the network round-trip, which is
     * what makes a wide discovery fan-out safe to bound by the pool size. Prefetched bytes are
     * offered to {@link #footerBytes} best-effort; the parse never depends on that entry
     * surviving. Concurrent callers for the same file share one GET via
     * {@link ParsedFooterCache#getOrLoadAsync}; the flight publishes into {@link #parsedFooters}
     * after parse and integrity, under the same key {@link #loadFooter} uses. If the parsed footer
     * is already cached, {@link #loadFooterAsync} completes from it on {@code executor} with no I/O.
     * <p>
     * Anomalies (short file, missing {@code PAR1}, short GET, footer larger than the file or
     * {@link #MAX_FOOTER_READ_BYTES}) complete {@code listener} with
     * {@link #newInvalidParquetFileException} and never call
     * {@link #metadata(StorageObject)} or {@code adapter.newStream()}. Encrypted {@code PARE}
     * footers take that failure path too.
     * <p>
     * Contract note: {@link StorageObject#length()} is read synchronously on the calling thread before
     * the async prefetch is dispatched. This is I/O-free when {@code object} was built from a directory
     * listing (the resolver always seeds it via a {@link org.elasticsearch.xpack.esql.datasources.spi.ListingHint},
     * so {@code length()} returns the known size). A caller that constructs {@code object} without a
     * known length makes this a blocking stat/HEAD on the calling thread — such callers should dispatch
     * {@code metadataAsync} on an executor themselves.
     */
    @Override
    public void metadataAsync(StorageObject object, Executor executor, ActionListener<SourceMetadata> listener) {
        loadFooterAsync(object, executor, listener.map(footer -> buildFooterMetadata(object, footer)));
    }

    /**
     * Byte-pipe footer load for every {@code *Async} caller. {@link #parsedFooters} hit is CPU-only
     * on {@code executor}. Otherwise one coalesced GET via {@link StorageObject#readBytesAsync},
     * then CPU {@code readFooter} on {@link TailBackedInputFile}. Never {@code adapter.newStream()}.
     * The parse listener is the flight listener so {@link #parseTailOnExecutor} drops breaker
     * charge before waiters run {@link #buildFooterMetadata} or {@link #rangesWithoutTypes}.
     */
    private void loadFooterAsync(StorageObject object, Executor executor, ActionListener<ParsedParquetFooter> listener) {
        final FooterByteCache.Key cacheKey;
        final long length;
        try {
            cacheKey = FooterByteCache.Key.keyFor(object);
            length = cacheKey != null ? cacheKey.fileLength() : object.lengthForFooterCacheKey();
        } catch (Exception e) {
            listener.onFailure(e);
            return;
        }

        if (length < PARQUET_TRAILER_BYTES) {
            listener.onFailure(invalidParquet("is not a Parquet file (length is too low: " + length + ")"));
            return;
        }

        if (cacheKey == null) {
            // An unversioned object has no key to cache under, so its footer is read from storage every time.
            prefetchAndParseFooterAsync(object, length, null, executor, listener);
            return;
        }

        ParsedParquetFooter parsed = parsedFooters.get(cacheKey);
        if (parsed != null) {
            executor.execute(() -> listener.onResponse(parsed));
            return;
        }

        parsedFooters.getOrLoadAsync(cacheKey, executor, flight -> {
            // The byte cache can wait for another reader's in-flight load, even when overwriting an entry.
            FooterByteCache.Key byteCacheKey = StorageRetryCancellation.isSpeculativeRead() ? null : cacheKey;
            byte[] cached = byteCacheKey == null ? null : footerBytes.get(byteCacheKey);
            if (cached != null) {
                completeFromAvailableTail(object, length, cacheKey, cached, TailSource.FOOTER_CACHE, executor, flight);
                return;
            }
            prefetchAndParseFooterAsync(object, length, byteCacheKey, executor, flight);
        }, listener);
    }

    /**
     * Prefetches the Parquet footer tail via {@link StorageObject#readBytesAsync} and hands the
     * buffer to {@link #completeFromAvailableTail}. A short GET fails the listener; it does not
     * fall back to a stream parse. The GET stays charged until parse finishes (or this path fails).
     */
    private void prefetchAndParseFooterAsync(
        StorageObject object,
        long length,
        FooterByteCache.Key cacheKey,
        Executor executor,
        ActionListener<ParsedParquetFooter> listener
    ) {
        int tailLen = (int) Math.min(FOOTER_TAIL_PREFETCH_BYTES, length);
        DirectBufferFactory factory = DirectBufferFactory.forBreaker(blockFactory.breaker());

        object.readBytesAsync(length - tailLen, tailLen, factory, executor, ActionListener.wrap(tail -> {
            boolean transferred = false;
            try {
                int remaining = tail.buffer().remaining();
                if (remaining != tailLen) {
                    Exception e = invalidParquetShortRead(object, tailLen, remaining);
                    tail.close();
                    transferred = true;
                    listener.onFailure(e);
                    return;
                }
                transferred = true;
                completeFromAvailableTail(object, length, cacheKey, tail, executor, listener);
            } catch (Throwable t) {
                tail.close();
                transferred = true;
                listener.onFailure(asExceptionFailure(t));
                if (t instanceof Error err) {
                    throw err;
                }
            } finally {
                if (transferred == false) {
                    tail.close();
                }
            }
        }, listener::onFailure));
    }

    /**
     * Parses {@code tailBytes} when they already cover {@code F+8}, otherwise issues an exact-range
     * {@link StorageObject#readBytesAsync} for the footer region. Trailer-declared regions larger
     * than {@link #MAX_FOOTER_READ_BYTES} (or a lowered test cap) fail as an invalid Parquet file
     * before the second GET; they do not fall back to {@code adapter.newStream()}. Regions larger
     * than {@link FooterByteCache#maxEntryBytes()} are still read and parsed, then skipped by
     * {@link FooterByteCache#put}.
     */
    private void completeFromAvailableTail(
        StorageObject object,
        long length,
        FooterByteCache.Key cacheKey,
        byte[] tailBytes,
        TailSource tailSource,
        Executor executor,
        ActionListener<ParsedParquetFooter> listener
    ) {
        int footerLength = footerLengthFromTrailer(ByteBuffer.wrap(tailBytes));
        Exception invalid = declaredFooterError(object, length, footerLength);
        if (invalid != null) {
            listener.onFailure(invalid);
            return;
        }
        long footerRegion = (long) footerLength + PARQUET_TRAILER_BYTES;
        if (footerRegion <= tailBytes.length) {
            parseTailOnExecutor(object, length, tailBytes, () -> {}, cacheKey, tailSource, executor, listener);
            return;
        }
        readExactFooterAndParse(object, length, cacheKey, (int) footerRegion, executor, listener);
    }

    /**
     * Same as {@link #completeFromAvailableTail(StorageObject, long, FooterByteCache.Key, byte[], TailSource, Executor, ActionListener)}
     * but keeps {@code tail} charged until parse (or closes it before an exact-range GET).
     */
    private void completeFromAvailableTail(
        StorageObject object,
        long length,
        FooterByteCache.Key cacheKey,
        DirectReadBuffer tail,
        Executor executor,
        ActionListener<ParsedParquetFooter> listener
    ) {
        boolean transferred = false;
        try {
            int footerLength = footerLengthFromTrailer(tail.buffer());
            Exception invalid = declaredFooterError(object, length, footerLength);
            if (invalid != null) {
                tail.close();
                transferred = true;
                listener.onFailure(invalid);
                return;
            }
            long footerRegion = (long) footerLength + PARQUET_TRAILER_BYTES;
            if (footerRegion <= tail.buffer().remaining()) {
                ChargedFooterBytes charged = bytesForParse(tail);
                transferred = true;
                if (charged.reusedHeapArray() == false) {
                    tail.close();
                }
                parseTailOnExecutor(
                    object,
                    length,
                    charged.bytes(),
                    charged.release(),
                    cacheKey,
                    TailSource.STORAGE_READ,
                    executor,
                    listener
                );
                return;
            }
            transferred = true;
            tail.close();
            readExactFooterAndParse(object, length, cacheKey, (int) footerRegion, executor, listener);
        } catch (Throwable t) {
            tail.close();
            transferred = true;
            listener.onFailure(asExceptionFailure(t));
            if (t instanceof Error err) {
                throw err;
            }
        } finally {
            if (transferred == false) {
                tail.close();
            }
        }
    }

    /** Invalid declared footer length, or {@code null} if the trailer is usable. */
    @Nullable
    private Exception declaredFooterError(StorageObject object, long length, int footerLength) {
        if (footerLength <= 0) {
            return invalidParquet("is not a Parquet file. Expected magic number at tail");
        }
        long footerRegion = (long) footerLength + PARQUET_TRAILER_BYTES;
        if (footerRegion > Integer.MAX_VALUE || footerRegion > length) {
            return invalidParquet("footer length " + footerLength + " exceeds file length " + length);
        }
        if (footerRegion > maxFooterReadBytes) {
            return footerOverReadCap(footerLength);
        }
        return null;
    }

    private IllegalArgumentException footerOverReadCap(int footerLength) {
        return invalidParquet("footer length " + footerLength + " exceeds maximum " + maxFooterReadBytes);
    }

    private void readExactFooterAndParse(
        StorageObject object,
        long length,
        FooterByteCache.Key cacheKey,
        int exactLen,
        Executor executor,
        ActionListener<ParsedParquetFooter> parsed
    ) {
        DirectBufferFactory factory = DirectBufferFactory.forBreaker(blockFactory.breaker());
        object.readBytesAsync(length - exactLen, exactLen, factory, executor, ActionListener.wrap(footerBuf -> {
            boolean transferred = false;
            try {
                int remaining = footerBuf.buffer().remaining();
                if (remaining != exactLen) {
                    Exception e = invalidParquetShortRead(object, exactLen, remaining);
                    footerBuf.close();
                    transferred = true;
                    parsed.onFailure(e);
                    return;
                }
                ChargedFooterBytes charged = bytesForParse(footerBuf);
                transferred = true;
                if (charged.reusedHeapArray() == false) {
                    footerBuf.close();
                }
                parseTailOnExecutor(
                    object,
                    length,
                    charged.bytes(),
                    charged.release(),
                    cacheKey,
                    TailSource.STORAGE_READ,
                    executor,
                    parsed
                );
            } catch (Throwable t) {
                footerBuf.close();
                transferred = true;
                parsed.onFailure(asExceptionFailure(t));
                if (t instanceof Error err) {
                    throw err;
                }
            } finally {
                if (transferred == false) {
                    footerBuf.close();
                }
            }
        }, parsed::onFailure));
    }

    /**
     * Heap wrap of the GET (production): reuse {@code array()} so parse stays on the request
     * breaker; {@code owned} is closed after parse. Otherwise charge a copy, then the caller
     * closes the GET buffer and this releasable uncharges the copy after parse.
     */
    private ChargedFooterBytes bytesForParse(DirectReadBuffer owned) {
        ByteBuffer bb = owned.buffer().duplicate();
        if (bb.hasArray() && bb.arrayOffset() == 0 && bb.position() == 0 && bb.remaining() == bb.array().length) {
            return new ChargedFooterBytes(bb.array(), owned, true);
        }
        CircuitBreaker ioBreaker = LocalCircuitBreaker.forAsyncIo(blockFactory.breaker());
        int n = bb.remaining();
        ioBreaker.addEstimateBytesAndMaybeBreak(n, "parquet footer copy");
        byte[] copy;
        try {
            copy = UninitializedArrays.newByteArray(n);
            bb.get(copy);
        } catch (Throwable t) {
            ioBreaker.addWithoutBreaking(-n);
            throw t;
        }
        AtomicBoolean released = new AtomicBoolean();
        return new ChargedFooterBytes(copy, () -> {
            if (released.compareAndSet(false, true)) {
                ioBreaker.addWithoutBreaking(-n);
            }
        }, false);
    }

    private record ChargedFooterBytes(byte[] bytes, Releasable release, boolean reusedHeapArray) {}

    private static IllegalArgumentException invalidParquetShortRead(StorageObject object, int expected, int actual) {
        return invalidParquet("short read of footer: expected " + expected + " bytes, got " + actual);
    }

    private static String safeObjectName(StoragePath path) {
        return path.objectName();
    }

    /**
     * Where the tail came from. Only bytes this flight read from storage are stored. Re-storing a
     * cache-served tail would at best relink the LRU for an entry the serving read already renewed, and at
     * worst revive a key the cache has since released: this guard is evaluated on the executor after the
     * parse, so the entry may have expired or been evicted against the byte budget by then, and the value
     * going back would have no storage read behind it.
     */
    private enum TailSource {
        STORAGE_READ,
        FOOTER_CACHE
    }

    /**
     * Parses the footer directly from the prefetched {@code tailBytes} (a suffix of the file ending at
     * {@code length}) on {@code executor}, completing {@code listener}. Parsing from the byte array is
     * deliberate: it does not depend on the {@link FooterByteCache} surviving between the async read
     * and the parse (a wide concurrent discovery could otherwise evict the tail against the cache's
     * byte budget and force a blocking re-read on the executor thread). Bytes read from storage are
     * additionally offered to the cache best-effort after a successful parse so a later split-discovery
     * pass can reuse them, but correctness never depends on that. Bytes the cache served are not stored
     * again, so a key the cache has released is not revived with no storage read behind it. {@code listener} is the
     * {@link ParsedFooterCache#getOrLoadAsync} flight listener: {@code release} uncharges the GET
     * (or the heap copy) after parse, success or failure, and always before that listener is
     * notified so waiters run {@link #buildFooterMetadata} / {@link #rangesWithoutTypes} after the
     * request-breaker charge is gone, and a parse-time {@link CircuitBreakingException} cannot
     * complete with leftover charge. The flight {@link ParsedFooterCache#put}s after parse and
     * integrity; convert/extract failures do not roll that put back.
     */
    private void parseTailOnExecutor(
        StorageObject object,
        long length,
        byte[] tailBytes,
        Releasable release,
        FooterByteCache.Key cacheKey,
        TailSource tailSource,
        Executor executor,
        ActionListener<ParsedParquetFooter> listener
    ) {
        ActionListener<ParsedParquetFooter> released = ActionListener.releaseBefore(release, listener);
        AtomicBoolean delivered = new AtomicBoolean();
        try {
            executor.execute(() -> {
                try {
                    ParsedParquetFooter footer = parseParsedFooterFromTail(object, length, tailBytes);
                    if (tailSource == TailSource.STORAGE_READ && cacheKey != null) {
                        boolean sliceOnly = tailBytes.length < length && tailOverBudget(tailBytes.length);
                        footerBytes.put(cacheKey, sliceOnly ? footerSlice(tailBytes) : tailBytes);
                    }
                    delivered.set(true);
                    released.onResponse(footer);
                } catch (Throwable t) {
                    if (delivered.compareAndSet(false, true)) {
                        released.onFailure(asExceptionFailure(t));
                    }
                    if (t instanceof Error err) {
                        throw err;
                    }
                }
            });
        } catch (Throwable t) {
            if (delivered.compareAndSet(false, true)) {
                released.onFailure(asExceptionFailure(t));
            }
            if (t instanceof Error err) {
                throw err;
            }
        }
    }

    private static Exception asExceptionFailure(Throwable t) {
        return t instanceof Exception e ? e : new ElasticsearchException("parquet footer parse failed", t);
    }

    /**
     * Parses a Parquet {@link ParquetMetadata} footer from an in-memory suffix of the file
     * ({@code tailBytes} covering {@code [length - tailBytes.length, length)}) and runs
     * {@link #validateFooterIntegrity} before async flight publication into {@link #parsedFooters}.
     * Malformed footers surface as the same invalid-Parquet {@link IllegalArgumentException}
     * the synchronous path produces. {@link CircuitBreakingException} and other
     * {@link ElasticsearchException}s pass through.
     */
    private ParsedParquetFooter parseParsedFooterFromTail(StorageObject object, long length, byte[] tailBytes) throws IOException {
        ParsedParquetFooter footer = parseFooterFromTail(object, length, tailBytes);
        validateFooterIntegrity(footer.metadata().getFileMetaData().getSchema(), footer.metadata().getBlocks());
        return footer;
    }

    /**
     * Parses a Parquet {@link ParquetMetadata} footer from an in-memory suffix of the file
     * ({@code tailBytes} covering {@code [length - tailBytes.length, length)}) without running
     * {@link #validateFooterIntegrity}, preserving the synchronous parse/validation boundary.
     */
    private ParsedParquetFooter parseFooterFromTail(StorageObject object, long length, byte[] tailBytes) throws IOException {
        TailBackedInputFile inputFile = new TailBackedInputFile(safeObjectName(object.path()), length, tailBytes);
        ParquetReadOptions options = readOptionsBuilder().build();
        try (
            SeekableInputStream stream = inputFile.newStream();
            Releasable parseCharge = chargeFooterParse(footerLengthFromTrailer(ByteBuffer.wrap(tailBytes)), length)
        ) {
            try {
                return readFooterKeepingExactness(inputFile, options, stream);
            } catch (RuntimeException e) {
                throw rethrowStructuralFooterFailure(e);
            }
        }
    }

    /**
     * An {@link InputFile} whose bytes are an in-memory suffix of a larger file. It reports the true
     * {@code fileLength} (so footer offsets computed from the trailer remain valid) but only serves
     * reads that fall within the prefetched tail {@code [fileLength - tail.length, fileLength)}; any
     * read below that throws, which for a footer-only parse never happens.
     */
    private static final class TailBackedInputFile implements org.apache.parquet.io.InputFile {
        private final String objectName;
        private final long fileLength;
        private final byte[] tail;

        TailBackedInputFile(String objectName, long fileLength, byte[] tail) {
            this.objectName = objectName;
            this.fileLength = fileLength;
            this.tail = tail;
        }

        @Override
        public long getLength() {
            return fileLength;
        }

        @Override
        public String toString() {
            return objectName;
        }

        @Override
        public SeekableInputStream newStream() {
            return new TailBackedSeekableInputStream(fileLength - tail.length, tail);
        }

        ByteBuffer footerView(long footerStart, int footerLen) throws IOException {
            long tailStart = fileLength - tail.length;
            long rel = footerStart - tailStart;
            if (rel < 0 || rel + footerLen > tail.length) {
                throw new IOException("Parquet footer read at " + footerStart + " outside prefetched tail of length " + tail.length);
            }
            return ByteBuffer.wrap(tail, (int) rel, footerLen).slice();
        }
    }

    /** {@link SeekableInputStream} over a byte array positioned at file offset {@code tailStart}. */
    private static final class TailBackedSeekableInputStream extends SeekableInputStream {
        private final long tailStart;
        private final byte[] tail;
        private long pos;

        TailBackedSeekableInputStream(long tailStart, byte[] tail) {
            this.tailStart = tailStart;
            this.tail = tail;
            this.pos = tailStart;
        }

        private int index() throws IOException {
            long rel = pos - tailStart;
            if (rel < 0 || rel > tail.length) {
                throw new IOException("Parquet footer read at " + pos + " outside prefetched tail of length " + tail.length);
            }
            return (int) rel;
        }

        @Override
        public long getPos() {
            return pos;
        }

        @Override
        public void seek(long newPos) {
            pos = newPos;
        }

        @Override
        public int read() throws IOException {
            int i = index();
            if (i >= tail.length) {
                return -1;
            }
            pos++;
            return tail[i] & 0xFF;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            int i = index();
            if (i >= tail.length) {
                return -1;
            }
            int n = Math.min(len, tail.length - i);
            System.arraycopy(tail, i, b, off, n);
            pos += n;
            return n;
        }

        @Override
        public int read(ByteBuffer buf) throws IOException {
            int i = index();
            int n = Math.min(buf.remaining(), tail.length - i);
            if (n <= 0) {
                return -1;
            }
            buf.put(tail, i, n);
            pos += n;
            return n;
        }

        @Override
        public void readFully(byte[] bytes) throws IOException {
            readFully(bytes, 0, bytes.length);
        }

        @Override
        public void readFully(byte[] bytes, int start, int len) throws IOException {
            int i = index();
            if (i + len > tail.length) {
                throw new java.io.EOFException("Parquet footer read past prefetched tail");
            }
            System.arraycopy(tail, i, bytes, start, len);
            pos += len;
        }

        @Override
        public void readFully(ByteBuffer buf) throws IOException {
            int i = index();
            int len = buf.remaining();
            if (i + len > tail.length) {
                throw new java.io.EOFException("Parquet footer read past prefetched tail");
            }
            buf.put(tail, i, len);
            pos += len;
        }

        @Override
        public void close() {}
    }

    /**
     * How many times its own size the parsed footer object graph is assumed to occupy. The footer's raw bytes are
     * already charged to the breaker by the read; deserialising them builds {@code SchemaElement}, {@code ColumnChunk},
     * {@code ColumnMetaData} and {@code Statistics} objects per column (and per row group) that the read charge never
     * sees, which is how a footer of a few hundred MB exhausts a small heap with the breaker nowhere near its limit.
     * Sized for the peak, not for what is retained: while the thrift {@code FileMetaData} is converted to
     * {@link ParquetMetadata}, the raw bytes, the thrift graph (about 4-5x the footer) and the converted metadata
     * (about 3-4x, roughly what {@link #estimateFooterWeightBytes} prices once cached) are all live, about 9-11x the
     * footer's size as measured for files of 200 to 2,000 columns.
     */
    static final long FOOTER_PARSE_EXPANSION = 10;

    static final String FOOTER_PARSE_BREAKER_LABEL = "parquet footer parse";

    /**
     * Charges the breaker for the objects parsing a footer of {@code footerLength} bytes is about to build, beyond the
     * bytes already charged for the read, so an oversized footer trips a 429 before it is deserialised rather than
     * after the node runs out of heap. Release the result once the parse has returned or failed. A non-positive
     * length (no trailer) or one longer than the file can hold (a corrupt trailer) charges nothing: the declared length
     * is untrusted, and the parse rejects such a file itself as invalid (a 400) rather than as a breaker trip.
     */
    private Releasable chargeFooterParse(int footerLength, long fileLength) {
        if (footerLength <= 0 || footerLength + (long) PARQUET_TRAILER_BYTES > fileLength) {
            return () -> {};
        }
        long bytes = (FOOTER_PARSE_EXPANSION - 1) * footerLength;
        CircuitBreaker breaker = blockFactory.breaker();
        breaker.addEstimateBytesAndMaybeBreak(bytes, FOOTER_PARSE_BREAKER_LABEL);
        return () -> breaker.addWithoutBreaking(-bytes);
    }

    /**
     * Reads the Parquet footer length from a buffer that ends at the file's final byte, i.e. the
     * last 8 readable bytes are the trailer {@code [footerLength:int32-le][PAR1]}. Returns {@code -1}
     * when the trailing magic is absent (foreign/encrypted footer, truncated file) so the async
     * caller can fail rather than trusting a bogus length. Encrypted {@code PARE} footers take that
     * path.
     */
    private static int footerLengthFromTrailer(ByteBuffer tail) {
        ByteBuffer bb = tail.duplicate();
        int n = bb.remaining();
        if (n < PARQUET_TRAILER_BYTES) {
            return -1;
        }
        int pos = bb.position();
        for (int i = 0; i < PARQUET_MAGIC.length; i++) {
            if (bb.get(pos + n - PARQUET_MAGIC.length + i) != PARQUET_MAGIC[i]) {
                return -1;
            }
        }
        int base = pos + n - PARQUET_TRAILER_BYTES;
        return (bb.get(base) & 0xFF) | ((bb.get(base + 1) & 0xFF) << 8) | ((bb.get(base + 2) & 0xFF) << 16) | ((bb.get(base + 3) & 0xFF)
            << 24);
    }

    /**
     * Validates footer-level invariants that, if violated, indicate a corrupt or unreadable file.
     * Checks that every column chunk uses a compression codec this reader implements, and that
     * required columns (maxDefinitionLevel == 0) do not report non-zero null counts in their
     * row-group statistics. Both refusals are {@link IllegalArgumentException} so they map to
     * HTTP 400. Unsupported codecs are readable from the footer, so they are refused here before
     * any page is fetched; {@link PrefetchedRowGroupBuilder} keeps a backstop on the read path.
     */
    static void validateFooterIntegrity(MessageType schema, List<BlockMetaData> rowGroups) {
        Set<CompressionCodecName> supported = PlainCompressionCodecFactory.supportedDecompressionCodecs();
        for (int rowGroupOrdinal = 0; rowGroupOrdinal < rowGroups.size(); rowGroupOrdinal++) {
            BlockMetaData rowGroup = rowGroups.get(rowGroupOrdinal);
            for (ColumnChunkMetaData col : rowGroup.getColumns()) {
                CompressionCodecName codec = col.getCodec();
                if (supported.contains(codec) == false) {
                    throw invalidParquet(
                        PlainCompressionCodecFactory.unsupportedDecompressionDetail(col.getPath().toDotString(), codec, rowGroupOrdinal)
                    );
                }
                String[] path = col.getPath().toArray();
                ColumnDescriptor desc = schema.getColumnDescription(path);
                if (desc != null && desc.getMaxDefinitionLevel() == 0) {
                    Statistics<?> stats = col.getStatistics();
                    if (stats != null && stats.getNumNulls() > 0) {
                        throw new IllegalArgumentException(
                            "Could not read the Parquet file: column ["
                                + col.getPath().toDotString()
                                + "] is declared required but row group reports "
                                + stats.getNumNulls()
                                + " null(s)"
                        );
                    }
                }
            }
        }
    }

    /**
     * Whether a repeated leaf is a <b>top-level</b> list — one addressable by the attribute name
     * {@code path[0]} (a 3-level {@code LIST} group or a legacy 2-level {@code repeated} field). A list
     * nested in a STRUCT is not: its attribute is the dotted {@code s.blist}, not {@code path[0] == "s"},
    * so it is left to the struct-nested-list work rather than mis-keyed here.
     */
    private static boolean isTopLevelListLeaf(MessageType parquetSchema, String[] path) {
        Type top = parquetSchema.getType(path[0]);
        return top.isPrimitive() || top.getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.ListLogicalTypeAnnotation;
    }

    @SuppressWarnings("rawtypes")
    private SourceStatistics extractStatistics(
        List<BlockMetaData> rowGroups,
        List<DatasetField> attributes,
        MessageType parquetSchema,
        ParsedParquetFooter.BoundExactness exactness
    ) {
        // No row groups is a real row count of 0, not a missing footer.
        long totalRows = 0;
        long totalSize = 0;
        Map<String, long[]> nullCounts = new HashMap<>();
        Map<String, Comparable[]> mins = new HashMap<>();
        Map<String, Comparable[]> maxs = new HashMap<>();
        Map<String, long[]> colSizes = new HashMap<>();
        // Columns for which at least one covering row group did not record a null_count statistic.
        // The null_count is an optional Parquet footer statistic (a conformant writer may omit it,
        // e.g. an Arrow null-typed / all-null column), so the per-column count cannot be summed into
        // a reliable total. We must report the null count as unknown for these rather than treating
        // a missing value as zero, otherwise COUNT(col) would be answered as the row count downstream.
        Set<String> unknownNullCounts = new HashSet<>();
        // Columns whose footer statistics are temporal but not representable in the scan's output unit
        // (a timestamp[us] value outside the date_nanos range, which the scan nulls out). For these the
        // physical min/max and null_count disagree with what a scan produces, so min/max are dropped and
        // the null count is treated as unknown — MIN/MAX/COUNT then fall back to a scan for that column.
        Set<String> poisonedTemporalStats = new HashSet<>();
        // Columns for which at least one row group holds values but records no min/max bound. The
        // file-level fold cannot determine the true extrema from the remaining row groups alone, so the
        // min and max are unservable. The null count, however, is tracked independently and stays valid
        // wherever every row group recorded it — COUNT is unaffected by this poison.
        Set<String> poisonedBounds = new HashSet<>();
        Set<String> poisonedMinBounds = new HashSet<>();
        Set<String> poisonedMaxBounds = new HashSet<>();

        for (int rowGroupIndex = 0; rowGroupIndex < rowGroups.size(); rowGroupIndex++) {
            BlockMetaData rowGroup = rowGroups.get(rowGroupIndex);
            totalRows += rowGroup.getRowCount();
            totalSize += rowGroup.getTotalByteSize();
            int columnIndex = 0;
            for (ColumnChunkMetaData col : rowGroup.getColumns()) {
                int physicalColumn = columnIndex++;
                String[] path = col.getPath().toArray();
                ColumnDescriptor desc = parquetSchema.getColumnDescription(path);
                if (desc != null && isMapOrVariantDescendedLeaf(parquetSchema, path)) {
                    // A MAP's key/value leaves — and a VARIANT's metadata/value/typed_value.* leaves — all
                    // collapse to the same logical name (they stop at the enclosing MAP/VARIANT group) and can
                    // be heterogeneously typed, so folding their footer stats into one entry trips the
                    // heterogeneity net in the min/max merge. Both groups are UNSUPPORTED downstream and their
                    // stats are never consumed, so skip those leaves entirely. See isMapOrVariantDescendedLeaf.
                    continue;
                }
                if (isShadowedLeaf(parquetSchema, path)) {
                    continue;
                }
                if (desc != null && desc.getMaxRepetitionLevel() > 0 && isTopLevelListLeaf(parquetSchema, path)) {
                    // Top-level list column: its leaf null_count/min/max are element-level and don't
                    // answer row-level COUNT / IS NOT NULL. Publish only a size marker under the attribute
                    // name (path[0]) so findColumn hits but the unknown null_count makes COUNT decline the
                    // footer fast path and scan, rather than the absent-column contract answering 0.
                    colSizes.merge(path[0], new long[] { col.getTotalUncompressedSize() }, (a, b) -> {
                        a[0] += b[0];
                        return a;
                    });
                    continue;
                }
                // Key non-top-level leaves on the flattener's logical leaf name so the stats bind to the
                // same attribute name the planner uses (a struct-nested list leaf answers.text.list.element
                // is surfaced as answers.text). MAP and VARIANT leaves are excluded above
                // (isMapOrVariantDescendedLeaf) because several of them share this one name yet can be
                // heterogeneously typed, which would fold into one entry and trip the min/max merge net.
                String colName = desc != null ? logicalLeafName(parquetSchema, path) : col.getPath().toDotString();
                colSizes.merge(colName, new long[] { col.getTotalUncompressedSize() }, (a, b) -> {
                    a[0] += b[0];
                    return a;
                });
                Statistics stats = col.getStatistics();
                // A repeated (LIST) leaf carries several values per row, so a stats-based
                // rowCount - nullCount is not a valid COUNT; treat its null count as unknown (as we
                // do for a missing statistic) so COUNT(col) falls back to a scan. Its min/max still
                // span every element, which matches ES|QL MIN/MAX over the multivalue, so those stay
                // collected below and remain pushable.
                if (stats == null || stats.isNumNullsSet() == false || isRepeatedLeaf(desc)) {
                    unknownNullCounts.add(colName);
                } else {
                    nullCounts.merge(colName, new long[] { stats.getNumNulls() }, (a, b) -> {
                        a[0] += b[0];
                        return a;
                    });
                }
                if (stats == null || stats.isEmpty()) {
                    // No statistics recorded for this row group: the null count is unknown (handled
                    // above) and so is whether the row group holds any non-null values. Without the
                    // null count we cannot confirm all rows are null, so the bounds are unservable.
                    poisonedBounds.add(colName);
                    continue;
                }
                if (stats.hasNonNullValue()) {
                    PrimitiveType pt = col.getPrimitiveType();
                    if (hasUsableBounds(stats, pt) == false) {
                        // A corrupt bound (a FIXED_LEN_BYTE_ARRAY DECIMAL/FLOAT16/UUID of the wrong width) says nothing about
                        // this row group's values, exactly like a missing one: the file-level min/max are unservable, the
                        // null count is not.
                        poisonedBounds.add(colName);
                        continue;
                    }
                    Object rawMin = stats.genericGetMin();
                    Object rawMax = stats.genericGetMax();
                    Object minVal = normalizeStatValue(rawMin, pt);
                    Object maxVal = normalizeStatValue(rawMax, pt);
                    if (minVal == null || maxVal == null) {
                        poisonedTemporalStats.add(colName);
                    } else {
                        // An inexact bound, or a UTF-8 bound whose raw [min, max] range cannot prove
                        // the endpoint survives Utf8Sanitizer.sanitize unchanged as the decoded extremum,
                        // must not be merged (or a sibling row group could discard U+FFFD).
                        // Row-group and page-index pruning read raw Statistics directly via
                        // Utf8Sanitizer.isSafeForRawStatsPruning.
                        if (exactness.minInexact(rowGroupIndex, physicalColumn)
                            || isUnservableUtf8MinBound(rawMin, rawMax, minVal, maxVal, pt)
                            || isUnservableMinBound(minVal, maxVal, pt)) {
                            poisonedMinBounds.add(colName);
                        } else {
                            mins.merge(colName, new Comparable[] { (Comparable) minVal }, (a, b) -> {
                                if (isNaNBound(a[0])) {
                                    a[0] = b[0];
                                } else if (isNaNBound(b[0]) == false && compareStatExtremum(a[0], b[0]) > 0) {
                                    a[0] = b[0];
                                }
                                return a;
                            });
                        }
                        if (exactness.maxInexact(rowGroupIndex, physicalColumn)
                            || isUnservableUtf8MaxBound(rawMin, rawMax, minVal, maxVal, pt)
                            || isUnservableMaxBound(minVal, maxVal, pt)) {
                            poisonedMaxBounds.add(colName);
                        } else {
                            maxs.merge(colName, new Comparable[] { (Comparable) maxVal }, (a, b) -> {
                                if (isNaNBound(a[0])) {
                                    a[0] = b[0];
                                } else if (isNaNBound(b[0]) == false && compareStatExtremum(a[0], b[0]) < 0) {
                                    a[0] = b[0];
                                }
                                return a;
                            });
                        }
                    }
                } else {
                    // Null count is set but no min/max recorded (e.g. a writer that omits bounds for
                    // large values while keeping the null_count). A non-repeated leaf whose null_count
                    // covers every row in this row group holds no candidates — bounds from other row
                    // groups remain valid. In every other case this row group may hold an extreme not
                    // captured by other groups, so the bounds are unservable.
                    boolean allRowsNull = isRepeatedLeaf(desc) == false
                        && stats.isNumNullsSet()
                        && stats.getNumNulls() == rowGroup.getRowCount();
                    if (allRowsNull == false) {
                        poisonedBounds.add(colName);
                    }
                }
            }
        }

        final long rowCount = totalRows;
        final long sizeBytes = totalSize;
        final long unitCount = rowGroups.size();
        Map<String, SourceStatistics.ColumnStatistics> columnStats = new HashMap<>();
        // Publish stats keyed by every dotted leaf the flattener produced an addressable
        // attribute for. Skip UNSUPPORTED — they will not bind to a planner attribute the
        // aggregate-pushdown layer can read stats off of, and over-depth / MAP / VARIANT / LIST<STRUCT>
        // groups surface as UNSUPPORTED here exactly so this filter removes them. Names match
        // the collection-loop's col.getPath().toDotString() exactly because
        // {@link #collectAttributes} concatenates the same Parquet child names with '.'.
        for (DatasetField attribute : attributes) {
            if (attribute.dataType() == DataType.UNSUPPORTED) {
                continue;
            }
            String name = attribute.name();
            long[] nc = nullCounts.get(name);
            Comparable[] mn = mins.get(name);
            Comparable[] mx = maxs.get(name);
            long[] cs = colSizes.get(name);
            if (nc != null || mn != null || mx != null || cs != null) {
                // A poisoned temporal column has an out-of-range timestamp[us] stat: the scan nulls those
                // values out, so both the physical min/max and the physical null count are unusable.
                final boolean poisoned = poisonedTemporalStats.contains(name);
                // At least one row group holds values but records no min/max for this column. The
                // file-level bounds cannot be trusted — the missing row group may hold a smaller or
                // larger value. Suppress min and max only; the null count remains valid wherever every
                // row group recorded it, so COUNT is unaffected.
                final boolean boundsUnknown = poisonedBounds.contains(name);
                // The null count is only known when every covering row group recorded it and the leaf is
                // not multivalue. A missing statistic or a repeated (LIST) leaf ({@code unknownNullCounts})
                // leaves the total unknown, so report {@link OptionalLong#empty()} and let COUNT(col) fall
                // back to a scan rather than counting the missing nulls as zero (which would return the row
                // count).
                final OptionalLong nullCount = nc != null && unknownNullCounts.contains(name) == false && poisoned == false
                    ? OptionalLong.of(nc[0])
                    : OptionalLong.empty();
                // Single-valued leaf with a known null_count: value_count is the non-null rows.
                // A repeated leaf or omitted num_nulls leaves this empty so MATCH stays AMBIGUOUS.
                final OptionalLong valueCount = nullCount.isPresent()
                    ? OptionalLong.of(rowCount - nullCount.getAsLong())
                    : OptionalLong.empty();
                final boolean minServable = poisoned == false && boundsUnknown == false && poisonedMinBounds.contains(name) == false;
                final boolean maxServable = poisoned == false && boundsUnknown == false && poisonedMaxBounds.contains(name) == false;
                // Omit the value and do not publish .min_unservable here. A file-level marker is copied onto
                // every row group by alignHarvestWithFold, which would drop an exact sibling group's bound.
                // A missing value whose null count is below the row count already poisons the cross-file fold.
                final Object minVal = mn != null && minServable && isNaNBound(mn[0]) == false ? mn[0] : null;
                final Object maxVal = mx != null && maxServable && isNaNBound(mx[0]) == false ? mx[0] : null;
                final long colSize = cs != null ? cs[0] : -1;
                columnStats.put(name, new SourceStatistics.ColumnStatistics() {
                    @Override
                    public OptionalLong nullCount() {
                        return nullCount;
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
                        return colSize >= 0 ? OptionalLong.of(colSize) : OptionalLong.empty();
                    }
                });
            }
        }

        return new SourceStatistics() {
            @Override
            public OptionalLong rowCount() {
                return OptionalLong.of(rowCount);
            }

            @Override
            public OptionalLong sizeInBytes() {
                return OptionalLong.of(sizeBytes);
            }

            @Override
            public OptionalLong readableUnitCount() {
                return OptionalLong.of(unitCount);
            }

            @Override
            public Optional<Map<String, ColumnStatistics>> columnStatistics() {
                return columnStats.isEmpty() ? Optional.empty() : Optional.of(columnStats);
            }
        };
    }

    /**
     * Resolves the raw {@link FilterPredicate} either from deferred pushed expressions (using the
     * actual file schema) or by unwrapping a pre-built {@link FilterCompat.FilterPredicateCompat}.
     * The optimized iterator uses the predicate to compute per-row-group {@link RowRanges} via
     * the column index, mirroring parquet-mr's {@code useColumnIndexFilter=true} behavior that
     * we lose by not calling {@code readNextFilteredRowGroup()}.
     */
    private ParquetPushedExpressions.TranslatedFilter resolveFilterPredicate(StorageObject object, MessageType schema) {
        if (pushedExpressions != null) {
            try {
                // Pass the declared formats and declared-type columns: without them the temporal and
                // unsigned-long arms cannot tell whether the scan rescales vs null-fills a column.
                return pushedExpressions.toTranslatedFilter(schema, declaredDateFormats, declaredTypeColumns);
            } catch (Exception e) {
                logger.warn("Failed to resolve Parquet filter predicate for [{}], proceeding without pushdown: {}", object.path(), e);
                return new ParquetPushedExpressions.TranslatedFilter(null, false, Set.of(), Set.of());
            }
        }
        if (pushedFilter instanceof FilterCompat.FilterPredicateCompat compat) {
            return new ParquetPushedExpressions.TranslatedFilter(compat.getFilterPredicate(), false, Set.of(), Set.of());
        }
        return new ParquetPushedExpressions.TranslatedFilter(null, false, Set.of(), Set.of());
    }

    /**
     * Resolves the record filter from the pre-built {@link FilterCompat.Filter} field.
     * This is only called when {@code resolveFilterPredicate} returned null (no deferred
     * expressions), so it never re-translates pushed expressions.
     */
    private FilterCompat.Filter resolveRecordFilter() {
        return FilterCompat.isFilteringRequired(pushedFilter) ? pushedFilter : FilterCompat.NOOP;
    }

    @Nullable
    private FilterPredicate resolvePruningPredicate(
        StorageObject object,
        MessageType parquetSchema,
        MessageType projectedSchema,
        List<DatasetField> attributes,
        List<DatasetField> projectedAttributes,
        ColumnInfo[] columnInfos,
        @Nullable List<DatasetField> resolvedAttributes
    ) {
        if (pruningExpressions == null) {
            return null;
        }
        Set<String> boundColumns = resolvedAttributes == null || resolvedAttributes.isEmpty()
            ? null
            : resolvedAttributes.stream()
                .map(DatasetField::name)
                .filter(n -> ColumnExtractor.ROW_POSITION_COLUMN.equals(n) == false)
                .collect(Collectors.toSet());
        Map<String, String[]> boundPhysicalPaths = new HashMap<>(Math.max(attributes.size(), projectedAttributes.size()));
        for (int i = 0; i < projectedAttributes.size(); i++) {
            String name = projectedAttributes.get(i).name();
            if (ColumnExtractor.ROW_POSITION_COLUMN.equals(name)) {
                continue;
            }
            ColumnInfo ci = columnInfos[i];
            if (ci == null
                || ci.descriptor() == null
                || ci.maxRepLevel() > 0
                || isMapOrVariantDescendedLeaf(projectedSchema, ci.descriptor().getPath())) {
                boundPhysicalPaths.put(name, null);
            } else {
                boundPhysicalPaths.put(name, ci.descriptor().getPath());
            }
        }
        if (expansion != null) {
            // A condition on a name below the list must not bind to a top-level column of the same dotted name, read or not.
            for (String name : pruningExpressions.referencedColumnNames()) {
                if (expansion.covers(name)) {
                    boundPhysicalPaths.put(name, null);
                }
            }
        }
        // Mirror validatePlannerTypesAgainstFile: any column whose file type is neither widening-compatible
        // with the planner's type nor a declared supported coercion will be null-filled (or dropped/failed
        // by validation), so footer pruning on its physical stats (e.g. IS NULL) must be declined.
        for (DatasetField attr : attributes) {
            String name = attr.name();
            if (ColumnExtractor.ROW_POSITION_COLUMN.equals(name)
                || attr.dataType() == DataType.NULL
                || attr.dataType() == DataType.UNSUPPORTED) {
                continue;
            }
            Type resolved = resolveFieldType(parquetSchema, name);
            if (resolved == null) {
                continue;
            }
            DataType actualInFile = convertParquetTypeToEsql(resolved);
            boolean declared = declaredTypeColumns.contains(name);
            boolean declaredCoercible = declared && supportsParquetDeclaredCoercion(actualInFile, attr.dataType());
            if (plannerTypeCompatibleWithFileDerivedType(attr.dataType(), actualInFile) == false && declaredCoercible == false) {
                boundPhysicalPaths.put(name, null);
            }
        }
        try {
            return pruningExpressions.toPruningFilterPredicate(parquetSchema, declaredDateFormats, boundColumns, boundPhysicalPaths);
        } catch (Exception e) {
            logger.debug("Failed to resolve Parquet pruning predicate for [{}], proceeding without pruning: {}", object.path(), e);
            return null;
        }
    }

    @Override
    public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
        // The synthetic {@link ColumnExtractor#ROW_POSITION_COLUMN} flows through the regular
        // read path: {@link #buildProjectedAttributes} types it as LONG and {@link #buildColumnInfos}
        // recognises the slot, so the iterator emits per-row file-global identities the same way
        // it emits any other column. Pushed filters, late materialization, page skipping, and
        // row-group skipping all stay on — each surviving row carries its identity, and the
        // matching extractor binds those identities back to the file's full footer.
        ParquetReaderCounters counters = context.readCounters() instanceof ParquetReaderCounters c ? c : null;
        ParquetStorageObjectAdapter parquetInputFile = new ParquetStorageObjectAdapter(
            object,
            footerBytes,
            blockFactory.breaker(),
            ioWatermark
        );
        long footerStartNanos = System.nanoTime();
        ParsedParquetFooter parsedFooter = loadFooter(object, parquetInputFile, counters);
        ParquetFileReader reader = openParquetFile(object, parquetInputFile, readOptionsBuilder().build(), parsedFooter.metadata());
        if (counters != null) {
            counters.addFooterRead(System.nanoTime() - footerStartNanos, sizeOrZero(object), reader.getFooter().getBlocks().size());
        }
        return buildIterator(
            object,
            parquetInputFile,
            reader,
            context.projectedColumns(),
            context.batchSize(),
            context.rowLimit(),
            context.readSchema(),
            // For full-file reads the iterator's footer is the file's footer; the deferred
            // extractor scopes itself to the same set of row groups. {@link #readRange} below
            // threads the unranged footer separately so the extractor can address rows in the
            // file's full address space even on a range-restricted scan.
            parsedFooter,
            // Full-file reads need no per-block file-global offset override — the iterator's
            // own row-group ordering already matches the file footer.
            null,
            filter -> openParquetFileCached(object, parquetInputFile, readOptionsBuilder().withRecordFilter(filter).build()),
            resolveErrorPolicy(context.errorPolicy()),
            context.informationalWarningSink(),
            context.sharedErrorBudget(),
            counters
        );
    }

    @Override
    public AggregatePushdownSupport aggregatePushdownSupport() {
        // The footer counts the rows of the file, and not the rows after expanding.
        return expansion == null ? new ParquetAggregatePushdownSupport() : AggregatePushdownSupport.UNSUPPORTED;
    }

    @Override
    public boolean supportsWholeFileCompression() {
        return false;
    }

    @Override
    public void bindAdmissionTracker(AdmissionTracker tracker) {
        ioWatermark.bindTracker(tracker);
    }

    @Override
    public String formatName() {
        return FormatNameResolver.FORMAT_PARQUET;
    }

    /**
     * Every extension this reader accepts. The plugin's {@code FormatSpec} derives from it, so the eager and
     * lazy registration surfaces cannot disagree.
     */
    public static final List<String> FILE_EXTENSIONS = List.of(".parquet", ".parq");

    @Override
    public List<String> fileExtensions() {
        return FILE_EXTENSIONS;
    }

    static boolean supportsParquetDeclaredCoercion(DataType from, DataType to) {
        return DeclaredTypeCoercions.supports(from, to) || (from == DataType.LONG && to == DataType.IP);
    }

    @Override
    public boolean supportsDeclaredCoercion(DataType from, DataType to) {
        return supportsParquetDeclaredCoercion(from, to);
    }

    @Override
    public RowPositionStrategy rowPositionStrategy() {
        // The parquet-mr iterator fills the {@code _rowPosition} slot natively from the file-global
        // row index it tracks through the row-group page reader.
        return PassThroughRowPositionStrategy.INSTANCE;
    }

    @Override
    public void close() throws IOException {
        // No resources to close at the reader level
    }

    @Override
    public List<SplitRange> discoverSplitRanges(StorageObject object) throws IOException {
        ParquetStorageObjectAdapter parquetInputFile = new ParquetStorageObjectAdapter(
            object,
            footerBytes,
            blockFactory.breaker(),
            ioWatermark
        );
        // Take the parsed footer straight from the cache rather than opening a ParquetFileReader.
        // This method needs row-group metadata only. loadFooter on a parsed-footer miss opens a
        // short-lived stream and reads the footer through it. That read charges the sliding window
        // — a FooterByteCache hit still copies into the window via fillFromCachedTail — and
        // releases the charge when the stream closes. Opening a ParquetFileReader would keep a
        // second stream for the reader's lifetime. That stream does not reserve the window unless
        // something reads it.
        return loadSplitRanges(object, loadFooter(object, parquetInputFile));
    }

    /**
     * {@link #parsedFooters} peek: listing {@code length()} plus a hash get, no GET. {@code null} on miss
     * so Phase-2 can keep hits off {@code ThrottledIterator}. A hit returns ranges cached beside the footer.
     */
    @Override
    public List<SplitRange> cachedSplitRanges(StorageObject object) {
        final FooterByteCache.Key cacheKey;
        try {
            cacheKey = FooterByteCache.Key.keyFor(object);
        } catch (Exception e) {
            return null;
        }
        if (cacheKey == null || cacheKey.fileLength() < PARQUET_TRAILER_BYTES) {
            return null;
        }
        ParsedParquetFooter parsed = parsedFooters.get(cacheKey);
        if (parsed == null) {
            return null;
        }
        return loadSplitRanges(object, parsed);
    }

    @Override
    public List<SplitRange> peekSplitRanges(StorageObject object, int maxRanges) {
        final FooterByteCache.Key key;
        try {
            key = FooterByteCache.Key.keyFor(object);
        } catch (IOException e) {
            return null;
        }
        CachedSplitRanges cached = key == null ? null : splitRanges.get(key);
        if (cached == null || cached.ranges.size() > maxRanges || cached.schemaMaxFields != schemaMaxFields) {
            return null;
        }
        return stampTypes(cached.ranges, cached.fileColumnTypes);
    }

    /**
     * Async split-range discovery via {@link #loadFooterAsync}: {@link #parsedFooters} hit is
     * CPU-only on {@code executor} (no GET). A miss uses {@code readBytesAsync} → parse rather than
     * {@code adapter.newStream()} + blocking {@code readFooter} on an ES|QL pool thread.
     */
    @Override
    public void discoverSplitRangesAsync(StorageObject object, Executor executor, ActionListener<List<SplitRange>> listener) {
        loadFooterAsync(object, executor, listener.map(footer -> loadSplitRanges(object, footer)));
    }

    /**
     * Ranges for a footer already in hand. Cached under the footer's key when that key exists;
     * a missing version computes and does not cache. Validation failures are not cached.
     */
    private List<SplitRange> loadSplitRanges(StorageObject object, ParsedParquetFooter parsed) {
        FooterByteCache.Key cacheKey;
        try {
            cacheKey = FooterByteCache.Key.keyFor(object);
        } catch (Exception e) {
            cacheKey = null;
        }
        ParquetMetadata footer = parsed.metadata();
        if (cacheKey == null || cacheKey.fileLength() < PARQUET_TRAILER_BYTES) {
            return stampTypes(
                attachSplitStats(rangesWithoutTypes(footer, parsed.exactness())),
                fileColumnTypes(footer.getFileMetaData().getSchema())
            );
        }
        CachedSplitRanges cached;
        try {
            cached = splitRanges.getOrLoad(cacheKey, key -> cacheEntry(parsed));
        } catch (ExecutionException e) {
            throw splitRangeLoadFailure(e);
        }
        return stampFromCache(cached, footer);
    }

    private CachedSplitRanges cacheEntry(ParsedParquetFooter parsed) {
        ParquetMetadata footer = parsed.metadata();
        List<SplitRange> ranges = attachSplitStats(rangesWithoutTypes(footer, parsed.exactness()));
        MessageType schema = footer.getFileMetaData().getSchema();
        return new CachedSplitRanges(List.copyOf(ranges), schemaMaxFields, fileColumnTypes(schema));
    }

    private List<SplitRange> stampFromCache(CachedSplitRanges cached, ParquetMetadata footer) {
        Map<String, DataType> types = cached.schemaMaxFields == schemaMaxFields
            ? cached.fileColumnTypes
            : fileColumnTypes(footer.getFileMetaData().getSchema());
        return stampTypes(cached.ranges, types);
    }

    private static List<SplitRange> attachSplitStats(List<SplitRange> ranges) {
        if (ranges.isEmpty()) {
            return ranges;
        }
        List<SplitRange> out = new ArrayList<>(ranges.size());
        for (SplitRange range : ranges) {
            out.add(range.withSplitStats(SplitStats.of(range.statistics())));
        }
        return out;
    }

    private static List<SplitRange> stampTypes(List<SplitRange> ranges, @Nullable Map<String, DataType> fileColumnTypes) {
        if (fileColumnTypes == null || ranges.isEmpty()) {
            return ranges;
        }
        List<SplitRange> typed = new ArrayList<>(ranges.size());
        for (SplitRange range : ranges) {
            typed.add(range.withFileColumnTypes(fileColumnTypes));
        }
        return typed;
    }

    private static RuntimeException splitRangeLoadFailure(ExecutionException e) {
        try {
            Throwable cause = ParsedFooterCache.rethrowStructural(e);
            if (cause instanceof RuntimeException re) {
                return re;
            }
            return new ElasticsearchException("failed to derive parquet split ranges", cause);
        } catch (IOException io) {
            return new ElasticsearchException("failed to derive parquet split ranges", io);
        }
    }

    private List<SplitRange> rangesWithoutTypes(ParquetMetadata footer, ParsedParquetFooter.BoundExactness exactness) {
        List<BlockMetaData> rowGroups = footer.getBlocks();
        if (rowGroups.isEmpty()) {
            return List.of();
        }
        MessageType parquetSchema = footer.getFileMetaData().getSchema();
        // Same refusal as metadata(): a covering aggregate can be answered from these stats without opening a page,
        // so a bad codec or a required column reporting nulls must fail here. The sync loader caches unvalidated.
        validateFooterIntegrity(parquetSchema, rowGroups);
        if (rowGroups.size() == 1) {
            BlockMetaData block = rowGroups.getFirst();
            Map<String, Object> stats = buildRowGroupStats(block, parquetSchema, exactness, 0);
            return List.of(new SplitRange(block.getStartingPos(), block.getCompressedSize(), stats));
        }
        List<SplitRange> ranges = new ArrayList<>(rowGroups.size());
        for (int i = 0; i < rowGroups.size(); i++) {
            BlockMetaData block = rowGroups.get(i);
            Map<String, Object> stats = buildRowGroupStats(block, parquetSchema, exactness, i);
            // Use the compressed on-disk size for the SplitRange length: this value is fed to
            // readRange() which builds a byte range end = startingPos + length for Parquet's
            // withRange(rangeStart, rangeEnd) filter. That filter includes a row group when its
            // starting position lies in the range, so the end must land at or before the next
            // row group's starting position. getTotalByteSize() returns the uncompressed size
            // (much larger than what is actually on disk), which would make adjacent ranges
            // overlap in byte space and cause Parquet to select each row group from multiple
            // splits, producing duplicate rows.
            ranges.add(new SplitRange(block.getStartingPos(), block.getCompressedSize(), stats));
        }
        List<SplitRange> coalesced = coalesceRowGroupRanges(ranges, DEFAULT_ROW_GROUP_MACRO_SPLIT_TARGET_BYTES);
        return coalesced.size() < 2 ? ranges : coalesced;
    }

    /**
     * This file's column types, flattened exactly as {@link #metadata} infers them from the same footer, so split
     * discovery can interpret the footer statistics of a file whose types resolution never captured. {@code null}
     * when the footer is wider than the schema cap: inference would reject that file too, and without types its
     * statistics are simply left untrusted.
     */
    @Nullable
    private Map<String, DataType> fileColumnTypes(MessageType parquetSchema) {
        List<DatasetField> attributes;
        try {
            attributes = convertParquetSchemaToAttributes(parquetSchema);
        } catch (ExternalClientException e) {
            logger.debug("Parquet footer not flattened for split column types: [{}]", e.getMessage());
            return null;
        }
        Map<String, DataType> types = new HashMap<>(attributes.size());
        for (DatasetField attribute : attributes) {
            types.put(attribute.name(), attribute.dataType());
        }
        return Collections.unmodifiableMap(types);
    }

    @SuppressWarnings("rawtypes")
    private static Map<String, Object> buildRowGroupStats(
        BlockMetaData rowGroup,
        MessageType parquetSchema,
        ParsedParquetFooter.BoundExactness exactness,
        int rowGroupIndex
    ) {
        Map<String, Object> stats = new HashMap<>();
        stats.put(SourceStatisticsSerializer.STATS_ROW_COUNT, rowGroup.getRowCount());
        stats.put(SourceStatisticsSerializer.STATS_SIZE_BYTES, rowGroup.getTotalByteSize());
        int columnIndex = 0;
        for (ColumnChunkMetaData col : rowGroup.getColumns()) {
            int physicalColumn = columnIndex++;
            String[] path = col.getPath().toArray();
            ColumnDescriptor desc = parquetSchema.getColumnDescription(path);
            if (desc != null && isMapOrVariantDescendedLeaf(parquetSchema, path)) {
                // Skip map- and variant-descended leaves: their several leaves collapse to one logical name
                // that put() here would silently record as wrong last-writer-wins stats (value-over-key for a
                // MAP, one Variant internal over another for a VARIANT), and both groups are UNSUPPORTED
                // downstream so the stats are never consumed. Unlike extractStatistics there is no UNSUPPORTED
                // publish filter here, so this skip is the only thing keeping those keys out of a split's
                // serialized stats. Mirrors extractStatistics.
                continue;
            }
            if (isShadowedLeaf(parquetSchema, path)) {
                continue;
            }
            if (desc != null && desc.getMaxRepetitionLevel() > 0 && isTopLevelListLeaf(parquetSchema, path)) {
                // Top-level list column: size marker only under the attribute name (path[0]); the unknown
                // null_count makes COUNT decline the footer fast path and scan. Mirrors extractStatistics.
                stats.merge(
                    SourceStatisticsSerializer.columnSizeBytesKey(path[0]),
                    col.getTotalUncompressedSize(),
                    (a, b) -> ((Number) a).longValue() + ((Number) b).longValue()
                );
                continue;
            }
            // Publish non-top-level leaves under the flattener's logical leaf name (which stops at an
            // enclosing LIST/MAP/VARIANT) so a COUNT/MIN/MAX(answers.text) lookup resolves. The raw leaf path
            // "answers.text.list.element" would never be found by the planner's attribute name.
            // See extractStatistics for the logical-name keying rationale; MAP and VARIANT leaves are skipped
            // above (isMapOrVariantDescendedLeaf) since several of theirs collapse to one shared name.
            String colName = desc != null ? logicalLeafName(parquetSchema, path) : col.getPath().toDotString();
            stats.put(SourceStatisticsSerializer.columnSizeBytesKey(colName), col.getTotalUncompressedSize());
            Statistics colStats = col.getStatistics();
            if (colStats == null) {
                continue;
            }
            // Publish the null count ahead of the isEmpty() short-circuit, mirroring extractStatistics.
            // isNumNullsSet() implies isEmpty() == false, so this ordering is a clarity/consistency guard,
            // not a behaviour change. Omitting the key (unset) signals "unknown" downstream so COUNT(col)
            // falls back to a scan instead of being answered as num_values. A repeated (LIST) leaf carries
            // multiple values per row, so a stats-based {@code rowCount - nullCount} count is wrong: its
            // null count is withheld (left unset) too. The leaf min/max span every element, which is
            // exactly ES|QL MIN/MAX over the multivalue, so those stay published and remain pushable.
            if (colStats.isNumNullsSet() && isRepeatedLeaf(desc) == false) {
                long numNulls = colStats.getNumNulls();
                stats.put(SourceStatisticsSerializer.columnNullCountKey(colName), numNulls);
                stats.put(SourceStatisticsSerializer.columnValueCountKey(colName), rowGroup.getRowCount() - numNulls);
            }
            if (colStats.isEmpty()) {
                continue;
            }
            // A corrupt bound (a FIXED_LEN_BYTE_ARRAY DECIMAL/FLOAT16/UUID of the wrong width) is withheld with its pair, so
            // split pruning and MIN/MAX never see it; the null count above is unaffected.
            if (colStats.hasNonNullValue() && hasUsableBounds(colStats, col.getPrimitiveType())) {
                PrimitiveType pt = col.getPrimitiveType();
                Object rawMin = colStats.genericGetMin();
                Object rawMax = colStats.genericGetMax();
                Object minVal = normalizeStatValue(rawMin, pt);
                Object maxVal = normalizeStatValue(rawMax, pt);
                if (minVal == null || maxVal == null) {
                    // Out-of-range timestamp[us] stat: the scan nulls those values out, so the physical
                    // min/max and null count disagree with the scan. Drop min/max and the (already-published)
                    // null count so MIN/MAX/COUNT fall back to a scan for this column. Map values may not be
                    // null anyway (Map.copyOf below rejects nulls).
                    stats.remove(SourceStatisticsSerializer.columnNullCountKey(colName));
                    stats.remove(SourceStatisticsSerializer.columnValueCountKey(colName));
                } else {
                    // A flagged bound is a skip bound, not a MIN/MAX answer. The marker carries no value:
                    // a node that ignores the servable bit would otherwise serve the truncated string.
                    // UTF-8 Binary bounds whose raw [min, max] range cannot prove exactness after
                    // Utf8Sanitizer.sanitize (including malformed opposite endpoints or interior
                    // malformed bytes) are flagged here too so folding row groups into a macro-split
                    // cannot discard U+FFFD behind a sibling row group's extremum.
                    // Row-group and page-index pruning read raw Statistics directly via
                    // Utf8Sanitizer.isSafeForRawStatsPruning.
                    // A floating bound that is merely unservable still omits the key, as before.
                    if (exactness.minInexact(rowGroupIndex, physicalColumn)
                        || isUnservableUtf8MinBound(rawMin, rawMax, minVal, maxVal, pt)) {
                        stats.put(SourceStatisticsSerializer.columnMinUnservableKey(colName), Boolean.TRUE);
                    } else if (isUnservableFloatingBound(minVal, pt) == false) {
                        stats.put(SourceStatisticsSerializer.columnMinKey(colName), minVal);
                    }
                    if (exactness.maxInexact(rowGroupIndex, physicalColumn)
                        || isUnservableUtf8MaxBound(rawMin, rawMax, minVal, maxVal, pt)) {
                        stats.put(SourceStatisticsSerializer.columnMaxUnservableKey(colName), Boolean.TRUE);
                    } else if (isUnservableFloatingBound(maxVal, pt) == false) {
                        stats.put(SourceStatisticsSerializer.columnMaxKey(colName), maxVal);
                    }
                }
            }
        }
        return Map.copyOf(stats);
    }

    /**
     * True when a floating-point footer bound cannot stand for the scan's {@code MIN}/{@code MAX}, which skip NaN and
     * order {@code -0.0} below {@code 0.0}. A NaN bound says nothing about the finite values. Outside
     * {@code IEEE_754_TOTAL_ORDER} a writer may record a zero with either sign regardless of the data, and parquet-java
     * rewrites a zero minimum to {@code -0.0} and a zero maximum to {@code 0.0} on read, so a zero bound is not exact.
     * Covers {@code Double} (double, float16) and {@code Float} bounds.
     */
    static boolean isUnservableFloatingBound(Object bound, PrimitiveType primitiveType) {
        if (isFloatingPointColumn(primitiveType) == false) {
            return false;
        }
        double value;
        if (bound instanceof Double d) {
            value = d;
        } else if (bound instanceof Float f) {
            value = f;
        } else {
            return false;
        }
        if (Double.isNaN(value)) {
            return true;
        }
        return value == 0.0 && isTotalOrder(primitiveType) == false;
    }

    /**
     * True when a row group's footer minimum cannot stand for the scan's {@code MIN}. As
     * {@link #isUnservableFloatingBound} for the minimum alone, except that under {@code IEEE_754_TOTAL_ORDER} a minimum
     * and a maximum that are both NaN of the same sign describe a row group holding only NaN, which {@code MIN} skips.
     * That row group stays servable so that the fold across row groups can pass over it. A NaN on one side only, or NaN
     * bounds of opposite signs, may hide finite values and are not servable.
     */
    static boolean isUnservableMinBound(Object minBound, Object maxBound, PrimitiveType primitiveType) {
        return isOnlyNaNRowGroup(minBound, maxBound, primitiveType) == false && isUnservableFloatingBound(minBound, primitiveType);
    }

    /** The {@code MAX} counterpart of {@link #isUnservableMinBound}; the two bounds are judged independently. */
    static boolean isUnservableMaxBound(Object minBound, Object maxBound, PrimitiveType primitiveType) {
        return isOnlyNaNRowGroup(minBound, maxBound, primitiveType) == false && isUnservableFloatingBound(maxBound, primitiveType);
    }

    private static boolean isOnlyNaNRowGroup(Object minBound, Object maxBound, PrimitiveType primitiveType) {
        return isFloatingPointColumn(primitiveType)
            && isTotalOrder(primitiveType)
            && isNaNBound(minBound)
            && isNaNBound(maxBound)
            && isNegativeNaN(minBound) == isNegativeNaN(maxBound);
    }

    private static boolean isFloatingPointColumn(PrimitiveType primitiveType) {
        return primitiveType.getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.FLOAT
            || primitiveType.getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.DOUBLE
            || primitiveType.getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.Float16LogicalTypeAnnotation;
    }

    private static boolean isNaNBound(Object bound) {
        return (bound instanceof Double d && d.isNaN()) || (bound instanceof Float f && f.isNaN());
    }

    private static boolean isNegativeNaN(Object nanBound) {
        if (nanBound instanceof Float f) {
            return Float.floatToRawIntBits(f) < 0;
        }
        return Double.doubleToRawLongBits((Double) nanBound) < 0;
    }

    private static boolean isTotalOrder(PrimitiveType primitiveType) {
        ColumnOrder order = primitiveType.columnOrder();
        return order != null && order.getColumnOrderName() == ColumnOrder.ColumnOrderName.IEEE_754_TOTAL_ORDER;
    }

    /**
     * Compares two cross-row-group extremum candidates. BINARY/keyword extrema arrive here as {@code String}
     * (from {@link #normalizeStatValue}); they are ordered by the single shared UTF-8 keyword comparator
     * ({@link org.elasticsearch.xpack.esql.datasources.SourceStatisticsSerializer#compareKeywordUtf8}), matching
     * the runtime keyword MIN/MAX and the cross-file fold — NOT {@link String#compareTo}'s UTF-16 code units,
     * which disagree for supplementary (astral) chars vs BMP chars in {@code [U+E000..U+FFFF]}. Other stat types
     * compare naturally.
     */
    // Package-private for a direct unit test of the UTF-8 ordering (ParquetFormatReaderTests).
    @SuppressWarnings({ "rawtypes", "unchecked" })
    static int compareStatExtremum(Comparable a, Comparable b) {
        if (a instanceof String && b instanceof String) {
            return SourceStatisticsSerializer.compareKeywordUtf8(a, b);
        }
        // Last-resort net: heterogeneously typed extrema (e.g. a MAP key String against a value Long, or a
        // VARIANT's BINARY metadata against a shredded INT32 typed_value) must not cross-cast into a raw
        // ClassCastException. The statistics producers already skip map- and variant-descended leaves
        // (isMapOrVariantDescendedLeaf), so in production only same-type extrema reach here — a mismatch means
        // a fold regression upstream. Fail loudly under -ea (tests/CI) to catch it, and fall back to a safe 0
        // in production rather than crashing on the cross-cast.
        if (a.getClass() != b.getClass()) {
            assert false
                : "heterogeneous stat extrema ["
                    + a.getClass()
                    + "] vs ["
                    + b.getClass()
                    + "]; map- and variant-descended leaves must be skipped upstream";
            return 0;
        }
        return a.compareTo(b);
    }

    /**
     * Whether a row group's min and max may be published at all (see {@link ParquetColumnDecoding#isUsableStatBound}).
     * Checked before {@link #normalizeStatValue}, whose {@code null} means something stronger (the null count is
     * unusable too) and whose fallback would otherwise turn a rejected {@link Binary} into a String.
     */
    private static boolean hasUsableBounds(Statistics<?> stats, PrimitiveType primitiveType) {
        return ParquetColumnDecoding.isUsableStatBound(stats.genericGetMin(), primitiveType)
            && ParquetColumnDecoding.isUsableStatBound(stats.genericGetMax(), primitiveType);
    }

    /**
     * Normalizes Parquet-specific stat values to types that Elasticsearch can serialize, in the same unit
     * the scan path emits: date32 and {@code timestamp[ms]} to epoch-millis (DATETIME), {@code timestamp[us|ns]}
     * to epoch-nanos (DATE_NANOS), and TIME to its scan unit. Parquet {@link Binary} (BYTE_ARRAY / string) is
     * converted to String.
     * <p>
     * Returns {@code null} for a scaled-temporal column (see {@link ParquetColumnDecoding#hasTemporalStatEncoding})
     * whose statistic is not representable in the scan's output unit — i.e. a {@code timestamp[us]} value beyond
     * the {@code date_nanos} range, which the scan nulls out. Callers must treat {@code null} as "poison this
     * column's min/max and null count" so MIN/MAX/COUNT fall back to a scan rather than trusting a physical value
     * that disagrees with what the scan produces. A raw physical value is only returned for non-temporal columns
     * (and INT96, whose non-chronological footer stats keep their pre-existing fallback).
     * <p>
     * A {@code uint32} column's raw {@code INT32} stat is widened to its true unsigned magnitude
     * (see {@link ParquetColumnDecoding#isUnsignedInt32}), matching the SPI contract that stat
     * values must already be in ESQL's in-memory representation (here, the widened {@code LONG})
     * — otherwise a value above {@link Integer#MAX_VALUE} would sign-extend into a negative
     * {@code long} downstream (aggregate pushdown, split-skip classification), mirroring the fix
     * in {@link ParquetPushedExpressions#narrowLongToPhysicalInt32}.
     * <p>
     * Similarly, a {@code uint64} column's raw {@code INT64} stat is sign-flip-encoded (see
     * {@link ParquetColumnDecoding#encodeUnsignedLong}) to match ESQL's {@code UNSIGNED_LONG}
     * in-memory representation — the scan path already applies this same encoding to every value
     * it reads, so stats must match or MIN/MAX pushdown and split-skip classification would
     * compare against the wrong domain.
     * <p>
     * A Binary-backed FLOAT16 or DECIMAL column (logical type over BINARY/FIXED_LEN_BYTE_ARRAY,
     * resolved ESQL type DOUBLE) has its stat decoded to the same {@code double} the scan path
     * produces (see {@link ParquetColumnDecoding#decodeBinaryNumericStat}) — otherwise the stat
     * would fall through to the generic {@link Binary}-to-String conversion below, and the
     * DOUBLE-typed aggregate would fail trying to read it as a {@code Double}.
     * <p>
     * A {@code UUID} column renders KEYWORD as hex text, so its stat is formatted the same way rather than decoded
     * from its raw bytes as UTF-8, which no scanned value matches. The order survives: parquet-java orders UUID
     * bounds as unsigned bytes, and lowercase hex with the dashes at fixed positions sorts the same as UTF-8.
     */
    private static Object normalizeStatValue(Object value, PrimitiveType primitiveType) {
        if (ParquetColumnDecoding.hasTemporalStatEncoding(primitiveType)) {
            return ParquetColumnDecoding.decodeTemporalStat(value, primitiveType);
        }
        if (value instanceof Integer i && ParquetColumnDecoding.isUnsignedInt32(primitiveType)) {
            return Integer.toUnsignedLong(i);
        }
        if (value instanceof Long l && ParquetColumnDecoding.isUnsignedInt64(primitiveType)) {
            return ParquetColumnDecoding.encodeUnsignedLong(l);
        }
        Double binaryNumeric = ParquetColumnDecoding.decodeBinaryNumericStat(value, primitiveType);
        if (binaryNumeric != null) {
            return binaryNumeric;
        }
        if (value instanceof Binary binary
            && primitiveType.getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.UUIDLogicalTypeAnnotation) {
            // hasUsableBounds has withheld any other width, so this is the hex text the scan renders.
            return ParquetColumnDecoding.formatUuid(binary.getBytes());
        }
        if (value instanceof Binary binary) {
            return binary.toStringUsingUTF8();
        }
        return value;
    }

    /**
     * Returns {@code true} when a raw {@link Binary} column decoded as UTF-8 {@code String} cannot
     * prove {@code rawMin} equals the true decoded minimum across all raw values in
     * {@code [rawMin, rawMax]} after {@link Utf8Sanitizer#sanitize}. Reuses
     * {@code normalizedMin}/{@code normalizedMax} (only {@code String} for UUID and UTF-8 string
     * branches) to avoid re-decoding binary numeric stats such as {@code DECIMAL} or {@code FLOAT16}.
     */
    private static boolean isUnservableUtf8MinBound(
        Object rawMin,
        Object rawMax,
        Object normalizedMin,
        Object normalizedMax,
        PrimitiveType primitiveType
    ) {
        if (isUtf8StringStat(rawMin, rawMax, normalizedMin, normalizedMax, primitiveType)) {
            return Utf8Sanitizer.isExactRawMin(
                new BytesRef(((Binary) rawMin).getBytes()),
                new BytesRef(((Binary) rawMax).getBytes())
            ) == false;
        }
        return false;
    }

    /**
     * Returns {@code true} when a raw {@link Binary} column decoded as UTF-8 {@code String} cannot
     * prove {@code rawMax} equals the true decoded maximum across all raw values in
     * {@code [rawMin, rawMax]} after {@link Utf8Sanitizer#sanitize}.
     */
    private static boolean isUnservableUtf8MaxBound(
        Object rawMin,
        Object rawMax,
        Object normalizedMin,
        Object normalizedMax,
        PrimitiveType primitiveType
    ) {
        if (isUtf8StringStat(rawMin, rawMax, normalizedMin, normalizedMax, primitiveType)) {
            return Utf8Sanitizer.isExactRawMax(
                new BytesRef(((Binary) rawMin).getBytes()),
                new BytesRef(((Binary) rawMax).getBytes())
            ) == false;
        }
        return false;
    }

    private static boolean isUtf8StringStat(
        Object rawMin,
        Object rawMax,
        Object normalizedMin,
        Object normalizedMax,
        PrimitiveType primitiveType
    ) {
        return normalizedMin instanceof String
            && normalizedMax instanceof String
            && rawMin instanceof Binary
            && rawMax instanceof Binary
            && (primitiveType.getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.UUIDLogicalTypeAnnotation) == false;
    }

    static List<SplitRange> coalesceRowGroupRanges(List<SplitRange> rowGroupRanges, long targetBytes) {
        if (rowGroupRanges == null || rowGroupRanges.size() <= 1) {
            return List.of();
        }
        if (targetBytes <= 0) {
            return List.copyOf(rowGroupRanges);
        }

        List<SplitRange> sorted = new ArrayList<>(rowGroupRanges);
        sorted.sort(Comparator.comparingLong(SplitRange::offset));

        List<SplitRange> out = new ArrayList<>();
        long groupStart = -1;
        long groupEnd = -1;
        List<Map<String, Object>> pendingStats = new ArrayList<>();

        for (SplitRange range : sorted) {
            long start = range.offset();
            long length = range.length();
            long end = start + length;

            if (length >= targetBytes) {
                if (groupStart >= 0) {
                    out.add(new SplitRange(groupStart, groupEnd - groupStart, SourceStatisticsSerializer.mergeStatistics(pendingStats)));
                    pendingStats.clear();
                }
                out.add(new SplitRange(start, length, range.statistics()));
                groupStart = -1;
                groupEnd = -1;
                continue;
            }

            if (groupStart < 0) {
                groupStart = start;
                groupEnd = end;
            } else {
                groupEnd = Math.max(groupEnd, end);
            }
            pendingStats.add(range.statistics());

            if (groupEnd - groupStart >= targetBytes) {
                out.add(new SplitRange(groupStart, groupEnd - groupStart, SourceStatisticsSerializer.mergeStatistics(pendingStats)));
                groupStart = -1;
                groupEnd = -1;
                pendingStats.clear();
            }
        }

        if (groupStart >= 0) {
            out.add(new SplitRange(groupStart, groupEnd - groupStart, SourceStatisticsSerializer.mergeStatistics(pendingStats)));
        }

        return out;
    }

    /**
     * Reads only row groups whose starting position falls within {@code [rangeStart, rangeEnd)}.
     * The context's errorPolicy governs declared-coercion failures (fail_fast propagates,
     * anything else warns + nulls the cell); structural errors (corrupt page, bad footer) always
     * fail the read regardless of policy.
     */
    @Override
    public CloseableIterator<Page> readRange(StorageObject object, RangeReadContext context) throws IOException {
        long rangeStart = context.rangeStart();
        long rangeEnd = context.rangeEnd();
        ParquetReaderCounters counters = context.readCounters() instanceof ParquetReaderCounters c ? c : null;

        // The synthetic {@link ColumnExtractor#ROW_POSITION_COLUMN} flows through the regular
        // range path: the iterator gets file-global per-row-group offsets from the format reader
        // (computed against the full footer) and emits identities that the matching extractor
        // resolves against the same full footer — independent of which split owns each row group.

        ParquetStorageObjectAdapter parquetInputFile = ParquetStorageObjectAdapter.forRange(
            object,
            rangeEnd - rangeStart,
            footerBytes,
            blockFactory.breaker(),
            ioWatermark
        );
        ParquetReadOptions rangeOptions = readOptionsBuilder().withRange(rangeStart, rangeEnd).build();
        // Footer resolution order:
        // 1. context.fileContext() — per-producer fast path, single-writer/single-reader, no map
        // lookup; carries the footer across successive splits of the same file on one thread.
        // 2. parsedFooters ({@link ParsedFooterCache}): node-wide LRU keyed by (path, length, version);
        // shared across producer threads and across queries within the access TTL. The loader
        // explicitly uses unranged read options so the cached value is the full file footer (all
        // row groups) and is reusable by any split. On a miss the adapter stores the tail it reads in
        // the FooterByteCache when that read is admitted — see readFooterFromStorage for which object
        // sizes those are — and a later parse of this key then reads no bytes.
        // ParquetFileReader.open with a range only retains blocks whose midpoint falls in the
        // range, making getFooter() unusable for other splits — so we must always derive the
        // range-filtered metadata from the unranged full footer via filterBlocksByRange.
        ParsedParquetFooter parsedFooter;
        if (context.fileContext() instanceof ParsedParquetFooter cached) {
            parsedFooter = cached;
        } else {
            long t0 = System.nanoTime();
            parsedFooter = loadFooter(object, parquetInputFile, counters);
            if (counters != null) {
                counters.addFooterRead(System.nanoTime() - t0, sizeOrZero(object), parsedFooter.metadata().getBlocks().size());
            }
        }
        context.setFileContext(parsedFooter);
        ParquetMetadata fullFooter = parsedFooter.metadata();
        ParquetMetadata rangeMetadata = filterBlocksByRange(fullFooter, rangeStart, rangeEnd);
        ParquetFileReader reader = openParquetFile(object, parquetInputFile, rangeOptions, rangeMetadata);
        // For range-restricted reads the iterator only sees a subset of the file's blocks, but
        // the deferred-extraction identities must remain file-global so the extractor can later
        // bind them to the full footer. Compute the per-range-block file-global offsets up front
        // and hand them to the iterator. It uses them for a projected {@code _rowPosition} column, and
        // for an expansion to name the file row in a malformed-list failure.
        long[] rangeBlockGlobalOffsets = expansion != null
            || (context.projectedColumns() != null && context.projectedColumns().contains(ColumnExtractor.ROW_POSITION_COLUMN))
                ? computeRangeBlockFileGlobalOffsets(fullFooter, rangeStart, rangeEnd)
                : null;
        return buildIterator(
            object,
            parquetInputFile,
            reader,
            context.projectedColumns(),
            context.batchSize(),
            // Same remaining budget the whole-file path already threads into count-only,
            // baseline, and optimized iterators. Previously hard-coded NO_LIMIT so a range
            // split could over-read and the producer discarded surplus. The value is
            // state.rowsRemaining, so truncation here is equivalent and lets the optimized
            // path stop unread groups/pages.
            context.rowLimit(),
            context.resolvedAttributes(),
            // The deferred extractor scopes itself to the file's full footer rather than the
            // range-filtered subset, so the produced extractor can resolve any file-global
            // identity even one that lands outside this split's row groups.
            parsedFooter,
            rangeBlockGlobalOffsets,
            // fullFooter was resolved (and stashed into the context) above, so the re-open path
            // always reuses it rather than risk a re-parse through the no-footer overload.
            filter -> openParquetFile(
                object,
                parquetInputFile,
                readOptionsBuilder().withRange(rangeStart, rangeEnd).withRecordFilter(filter).build(),
                filterBlocksByRange(fullFooter, rangeStart, rangeEnd)
            ),
            resolveErrorPolicy(context.errorPolicy()),
            context.informationalWarningSink(),
            context.sharedErrorBudget(),
            counters
        );
    }

    /**
     * Hook used by the shared {@link #buildIterator} to re-open the underlying
     * {@link ParquetFileReader} with a record filter when the baseline (non-optimized) path
     * needs row-level filtering applied by parquet-mr. The caller closes the previous reader
     * before invoking the hook; the hook returns a fresh reader configured with the supplied
     * filter on top of whatever read options the originating {@link #read} or {@link #readRange}
     * call established (notably: {@code withRange} for {@link #readRange}). Centralising the
     * post-open construction lets {@code read} and {@code readRange} share filter resolution,
     * attribute derivation, and iterator construction without duplicating their divergent
     * setup logic.
     */
    @FunctionalInterface
    private interface FilteredReopener {
        ParquetFileReader reopen(FilterCompat.Filter recordFilter) throws IOException;
    }

    /**
     * Shared post-open machinery for {@link #read} and {@link #readRange}: resolves the pushed
     * predicate against the actual file schema, re-opens through {@code reopener} when the
     * baseline path requires record filtering, and instantiates the appropriate iterator
     * (optimized vs {@link ParquetColumnIterator}). The optimized path drives row-group
     * selection and page-level filtering itself via {@code RowGroupFilter +
     * ColumnIndexRowRangesComputer + PrefetchedRowGroupBuilder}, so parquet-mr never sees the
     * filter and the reader is not re-opened.
     *
     * @param resolvedAttributes planner-supplied attribute list for the column read path; when
     *                           {@code null} or empty, falls back to deriving attributes from
     *                           the file schema. {@link #read} always passes {@code null};
     *                           {@link #readRange} threads through the planner-resolved value
     *                           to skip redundant schema conversion across the splits of one
     *                           file (see {@code AsyncExternalSourceOperatorFactory}).
     * @param fullFooter         the unranged file footer used to scope deferred extraction.
     *                           {@link #read} passes {@code reader.getFooter()};
     *                           {@link #readRange} threads the cached unranged footer so the
     *                           extractor can resolve any file-global row identity even on
     *                           range-restricted reads.
     * @param rangeBlockGlobalOffsets per-row-group file-global first-row offsets when the
     *                                iterator only sees a subset of the file's row groups
     *                                (range-restricted read with {@code _rowPosition} in the
     *                                projection, or with an expansion); {@code null} for full-file
     *                                reads or when neither is requested.
     */
    private CloseableIterator<Page> buildIterator(
        StorageObject object,
        ParquetStorageObjectAdapter parquetInputFile,
        ParquetFileReader reader,
        List<String> projectedColumns,
        int batchSize,
        int rowLimit,
        List<DatasetField> resolvedAttributes,
        ParsedParquetFooter fullFooter,
        long[] rangeBlockGlobalOffsets,
        FilteredReopener reopener,
        ErrorPolicy errorPolicy,
        @Nullable Consumer<String> warningSink,
        @Nullable SharedErrorBudget sharedErrorBudget,
        @Nullable ParquetReaderCounters counters
    ) throws IOException {
        if (counters != null) {
            counters.setLateMaterializationEnabled(true);
        }
        try {
            FileMetaData fileMetaData = reader.getFileMetaData();
            MessageType parquetSchema = fileMetaData.getSchema();

            boolean useOptimized = optimizedReader && forceBaselinePath == false;
            boolean unprojected = projectedColumns == null || projectedColumns.isEmpty();
            String sharedPath = useOptimized || unprojected ? sharedReadPath(parquetSchema, projectedColumns) : null;
            if (sharedPath != null) {
                // The baseline read tells the two leaves apart, but evaluates no pushed expressions (FilterExec only rechecks
                // the non-YES ones) and hands deferred extraction no ColumnExtractorProducer. Neither read emits both
                // same-named columns of a read of every column: both would bind the same leaf.
                if (unprojected
                    || (useOptimized
                        && (expansion != null
                            || projectedColumns.contains(ColumnExtractor.ROW_POSITION_COLUMN)
                            || (pushedExpressions != null && pushedExpressions.evaluatedOnlyHere())))) {
                    throw new IllegalArgumentException(
                        "Cannot read ["
                            + sharedPath
                            + "] from ["
                            + safeObjectName(object.path())
                            + "]: the file has two columns with that path"
                    );
                }
                useOptimized = false;
            }
            ExpansionPlan.Resolved resolvedExpansion = ExpansionPlan.Resolved.NONE;
            if (expansion != null) {
                checkExpansion(useOptimized, projectedColumns);
                String fileLocation = safeObjectName(object.path());
                // Only the children that are projected are decoded: one that is asked for and not read cannot fail the read.
                resolvedExpansion = ExpansionPlan.resolve(
                    parquetSchema,
                    expansion.reading(projectedColumns),
                    fileLocation,
                    declaredTypeColumns,
                    declaredDateFormats
                );
                // Once for each split of the file, and the query is told through its warnings: not for the node's log.
                resolvedExpansion.nullReasons().forEach(reason -> logger.debug("In [{}], {}", fileLocation, reason));
            }
            ParquetPushedExpressions.TranslatedFilter translatedFilter = resolveFilterPredicate(object, parquetSchema);
            FilterPredicate filterPredicate = translatedFilter.predicate();
            if (filterPredicate != null) {
                if (counters != null) {
                    counters.markPredicatePushdownUsed();
                }
            }
            FilterCompat.Filter recordFilter = filterPredicate != null ? FilterCompat.get(filterPredicate) : resolveRecordFilter();

            // The optimized path drives row-group selection and page-level filtering itself
            // (via RowGroupFilter + ColumnIndexRowRangesComputer + PrefetchedRowGroupBuilder), so
            // parquet-mr never sees the filter and the reader does not need to be re-opened.
            if (useOptimized == false && FilterCompat.isFilteringRequired(recordFilter)) {
                reader.close();
                reader = reopener.reopen(recordFilter);
                fileMetaData = reader.getFileMetaData();
                parquetSchema = fileMetaData.getSchema();
            }
            // The framework passes planning-time resolved attributes for this query (AsyncExternalSourceOperatorFactory).
            // Reuse them to avoid redundant schema conversion work per split. We still read Parquet metadata to drive row groups.
            List<DatasetField> attributes = resolvedAttributes != null && resolvedAttributes.isEmpty() == false
                ? resolvedAttributes
                : convertParquetSchemaToAttributes(parquetSchema);
            List<DatasetField> projectedAttributes = buildProjectedAttributes(
                projectedColumns,
                attributes,
                parquetSchema,
                resolvedAttributes == null || resolvedAttributes.isEmpty()
            );
            int outputColumnCount = (projectedColumns == null || (projectedColumns.isEmpty() && expansion == null))
                ? attributes.size()
                : projectedColumns.size();
            // Count-only fast path: when the planner asks for zero data columns (e.g. a query
            // that only references {@code _file.*} virtual columns or a bare {@code COUNT(*)}
            // atop the source) and no query filter pushdown is active on this file, walk the row
            // group metadata (masked by any resolved footer pruning predicate) and emit
            // row-count-only pages instead of building a column iterator over the entire file
            // schema. Skipped when a row-level query predicate is active (record filter,
            // FilterPredicate, or {@link ParquetPushedExpressions}), or a list is expanded: the metadata counts
            // rows before expanding.
            boolean countOnly = resolvedExpansion.plan() == null
                && projectedColumns != null
                && projectedColumns.isEmpty()
                && filterPredicate == null
                && pushedExpressions == null
                && FilterCompat.isFilteringRequired(recordFilter) == false;
            // The iterators read a leaf through one stateful page reader per row group, so a second slot of the same name
            // would read nothing: each name is read once and its block goes to every slot naming it. Trailing predicate-only
            // columns are dropped. A count-only read reads no column, so same-named ones cannot collide.
            int[] outputBlocks = null;
            if (countOnly == false) {
                Map<String, Integer> readSlots = new HashMap<>();
                List<DatasetField> readAttributes = new ArrayList<>();
                int[] blocks = new int[outputColumnCount];
                for (int i = 0; i < projectedAttributes.size(); i++) {
                    DatasetField attr = projectedAttributes.get(i);
                    Integer slot = readSlots.putIfAbsent(attr.name(), readAttributes.size());
                    if (slot == null) {
                        slot = readAttributes.size();
                        readAttributes.add(attr);
                    } else if (readAttributes.get(slot).equals(attr) == false) {
                        throw new IllegalArgumentException(
                            "Cannot read ["
                                + attr.name()
                                + "] from ["
                                + safeObjectName(object.path())
                                + "]: the file has two columns with that path"
                        );
                    }
                    if (i < outputColumnCount) {
                        blocks[i] = slot;
                    }
                }
                if (projectedAttributes.size() != outputColumnCount || readAttributes.size() != outputColumnCount) {
                    outputBlocks = blocks;
                }
                projectedAttributes = readAttributes;
            }
            MessageType projectedSchema = null;
            ColumnInfo[] columnInfos = null;
            FilterPredicate pruningPredicate = null;
            if (useOptimized && pruningExpressions != null) {
                projectedSchema = buildProjectedSchema(parquetSchema, projectedAttributes, resolvedExpansion.plan());
                columnInfos = buildRowColumnInfos(projectedSchema, projectedAttributes);
                pruningPredicate = resolvePruningPredicate(
                    object,
                    parquetSchema,
                    projectedSchema,
                    attributes,
                    projectedAttributes,
                    columnInfos,
                    resolvedAttributes
                );
            }

            if (countOnly) {
                List<BlockMetaData> blocks = reader.getRowGroups();
                boolean[] pruningSurvivors = computePruningSurvivors(reader, blocks, pruningPredicate);
                // The count depends on the list even though no column of it is read. A file that gives no row has none to warn of.
                warnReadsNull(safeObjectName(object.path()), nullReasonsWithRows(resolvedExpansion, blocks, pruningSurvivors), warningSink);
                if (counters != null && pruningSurvivors != null) {
                    for (boolean kept : pruningSurvivors) {
                        counters.addRowGroupFiltered(kept);
                    }
                }
                return new ParquetCountOnlyIterator(reader, batchSize, rowLimit, pruningSurvivors);
            }

            if (projectedSchema == null) {
                projectedSchema = buildProjectedSchema(parquetSchema, projectedAttributes, resolvedExpansion.plan());
            }
            String createdBy = fileMetaData.getCreatedBy();
            boolean hasRecordFilter = forceBaselinePath || FilterCompat.isFilteringRequired(recordFilter);
            recordPerColumnMaterialization(projectedAttributes, useOptimized, counters);
            if (useOptimized) {
                CloseableIterator<Page> iter = createOptimizedIterator(
                    reader,
                    projectedSchema,
                    projectedAttributes,
                    columnInfos,
                    resolvedExpansion,
                    batchSize,
                    rowLimit,
                    createdBy,
                    object,
                    parquetInputFile,
                    filterPredicate,
                    translatedFilter.allConjunctsExact(),
                    translatedFilter.temporalBoundsColumns(),
                    translatedFilter.nonNegativeLongColumns(),
                    recordFilter,
                    pruningPredicate,
                    rangeBlockGlobalOffsets,
                    fullFooter,
                    errorPolicy,
                    warningSink,
                    sharedErrorBudget,
                    counters
                );
                if (outputBlocks != null) {
                    OptimizedParquetColumnIterator opci = iter instanceof OptimizedParquetColumnIterator direct ? direct
                        : iter instanceof DeferredWarnProducer deferred ? deferred.delegate
                        : null;
                    assert opci != null || iter instanceof ParquetCountOnlyIterator : "cannot map the blocks of " + iter;
                    if (opci != null) {
                        opci.setOutputBlocks(outputBlocks);
                    }
                }
                return iter;
            }
            CloseableIterator<Page> iter = new ParquetColumnIterator(
                reader,
                projectedSchema,
                projectedAttributes,
                batchSize,
                blockFactory,
                rowLimit,
                createdBy,
                // Messages and logs are the only readers of the iterator's location, so it is redacted here.
                safeObjectName(object.path()),
                hasRecordFilter,
                rangeBlockGlobalOffsets,
                counters,
                declaredDateFormats,
                declaredTypeColumns,
                errorPolicy,
                warningSink,
                sharedErrorBudget
            );
            return outputBlocks != null ? new ProjectedColumnIterator(iter, outputBlocks) : iter;
        } catch (Throwable t) {
            reader.close();
            throw t;
        }
    }

    private CloseableIterator<Page> createOptimizedIterator(
        ParquetFileReader reader,
        MessageType projectedSchema,
        List<DatasetField> projectedAttributes,
        @Nullable ColumnInfo[] precomputedColumnInfos,
        ExpansionPlan.Resolved resolvedExpansion,
        int batchSize,
        int rowLimit,
        String createdBy,
        StorageObject storageObject,
        InputFile inputFile,
        FilterPredicate filterPredicate,
        boolean allConjunctsExact,
        Set<ColumnPath> temporalBoundsColumns,
        Set<ColumnPath> nonNegativeLongColumns,
        FilterCompat.Filter recordFilter,
        @Nullable FilterPredicate pruningPredicate,
        long[] rowGroupFirstRowGlobalOverride,
        ParsedParquetFooter fullFooter,
        ErrorPolicy errorPolicy,
        @Nullable Consumer<String> warningSink,
        @Nullable SharedErrorBudget sharedErrorBudget,
        @Nullable ParquetReaderCounters counters
    ) {
        if (inputFile instanceof ParquetStorageObjectAdapter == false) {
            throw new ElasticsearchException(
                "optimized Parquet scan requires ParquetStorageObjectAdapter but got [" + inputFile.getClass().getName() + "]"
            );
        }
        ParquetStorageObjectAdapter adapter = (ParquetStorageObjectAdapter) inputFile;
        List<BlockMetaData> blocks = reader.getRowGroups();
        boolean[] pruningSurvivors = computePruningSurvivors(reader, blocks, pruningPredicate);
        ColumnInfo[] columnInfos = precomputedColumnInfos != null
            ? precomputedColumnInfos
            : buildRowColumnInfos(projectedSchema, projectedAttributes);
        String[] absentColumnWarnings = buildAbsentColumnWarnings(projectedAttributes, columnInfos, resolvedExpansion.childrenInFile());
        String fileLocation = safeObjectName(storageObject.path());
        String dropReason = validatePlannerTypesAgainstFile(
            logger,
            fileLocation,
            reader,
            projectedAttributes,
            columnInfos,
            declaredTypeColumns,
            errorPolicy,
            // A file that gives no row has no row whose list reads null, as on the read that needs no columns.
            nullReasonsWithRows(resolvedExpansion, blocks, pruningSurvivors),
            resolvedExpansion.unconvertible(),
            warningSink
        );
        if (dropReason != null) {
            ColumnarRowDropHelper.dropWholeRead(
                sharedErrorBudget,
                errorPolicy,
                fileLocation,
                rowCount(blocks, pruningSurvivors),
                dropReason
            );
            // Nothing of this file reaches the page, so nothing is decoded: a zero-limit count-only walk yields no
            // page and owns (and closes) the reader.
            return new ParquetCountOnlyIterator(reader, batchSize, 0);
        }

        // Pass the predicate column names so the metadata preload also batch-fetches dictionary
        // pages (and bloom filters when their length is known) for those columns. Without this,
        // RowGroupFilter would issue one synchronous range GET per row group per predicate column,
        // dominating wall time on remote storage. The pre-fetched bytes are then installed on the
        // adapter so the subsequent reads are served from memory. Dictionary pages the preload could
        // not locate (omitted dictionary_page_offset and no OffsetIndex, i.e. parquet-mr <= 1.10
        // writers) are not read synchronously either: computeSurvivingRowGroups drops the DICTIONARY
        // level for that row group instead.
        // Note: when the filter is supplied via the legacy FilterPredicateCompat path (no
        // pushedExpressions), we cannot resolve predicate column names here and fall back to the
        // existing per-row-group sync read path inside parquet-mr's RowGroupFilter.
        Set<String> predicateColumnPaths = recordFilter != null && pushedExpressions != null
            ? pushedExpressions.predicateColumnNames()
            : null;
        if (predicateColumnPaths != null && counters != null) {
            counters.addPredicateColumns(predicateColumnPaths);
        }

        // Gate ColumnIndex/OffsetIndex prefetch to the columns a plan actually consumes (see
        // computeIndexColumnPaths). A full scan with no filter and no threshold consumes none of
        // them, so this emits zero index ranges. Unfiltered LIMIT additionally fetches OffsetIndex
        // for the first K covering row groups so prefix page ranges can clip first-window I/O.
        // Only predicates whose ColumnIndexRowRangesComputer can narrow page ranges activate
        // page-index filtering; standalone UDPs (e.g. IP/CIDR dictionary filters) always return
        // RowRanges.all and skip ColumnIndex prefetch and page_index_used.
        Set<String> pageRangeColumnPaths = ColumnIndexRowRangesComputer.pageRangeColumns(filterPredicate);
        boolean pageRangeFilterActive = pageRangeColumnPaths.isEmpty() == false;
        boolean unfilteredLimit = unfilteredLimit(
            rowLimit,
            FilterCompat.isFilteringRequired(recordFilter),
            pageRangeFilterActive,
            pushedExpressions != null,
            dynamicThreshold != null,
            // Keyed on the mode alone, matching ColumnarRowDropHelper#forPolicy, so this decision and the
            // iterator's own cannot disagree about whether the read drops rows.
            errorPolicy != null && errorPolicy.mode() == ErrorPolicy.Mode.SKIP_ROW
        );
        IndexColumnPaths indexColumnPaths = computeIndexColumnPaths(
            FilterCompat.isFilteringRequired(recordFilter),
            pageRangeColumnPaths,
            pushedExpressions != null,
            pushedExpressions != null ? pushedExpressions.lateMaterializationColumnNames() : null,
            dynamicThreshold != null ? dynamicThreshold.columnName() : null,
            projectedSchema,
            unfilteredLimit ? rowLimit : NO_LIMIT
        );

        int offsetIndexRowGroupLimit = unfilteredLimit ? coveringRowGroupLimit(blocks, pruningSurvivors, rowLimit) : Integer.MAX_VALUE;
        // The preload and the column-chunk prefetch below are both served from the footer byte entry for
        // a small object, so re-seed it before either of them peeks the cache. See
        // ParquetStorageObjectAdapter#refillWholeFileFooter for why nothing else on this path would.
        adapter.refillWholeFileFooter();
        MessageType fileSchema = reader.getFileMetaData().getSchema();
        boolean[] dictUseful = null;
        boolean[] bloomUseful = null;
        List<Set<String>> dictionaryColumns = null;
        boolean[] statsSurvivors = null;
        ParquetBloomProbe.Request selectiveBloom = null;
        // Footer-only STATISTICS, then preload dictionary/bloom only where those levels can still
        // drop a group. Dictionary pages are the columns DictionaryPruning selects: a range whose
        // bounds do not already decide the leaf, and a large dictionary. An exact bound that
        // matches, a bound that contains every value, or an unprunable OR is left out. The open
        // path probes this same set.
        // Legacy FilterPredicateCompat (predicateColumnPaths == null) skips this and preloads
        // nothing here (no predicate column names). withSkipFilterLevelUsefulness preloads every
        // predicate column. All-false dictionary/bloom masks still fetch ColumnIndex/OffsetIndex for
        // groups STATISTICS (and footer pruning) kept; groups dropped fetch none.
        if (FilterCompat.isFilteringRequired(recordFilter)
            && predicateColumnPaths != null
            && filterPredicate != null
            && skipFilterLevelUsefulness == false) {
            statsSurvivors = new boolean[blocks.size()];
            List<BlockMetaData> statsCandidates = filterBlocksByMask(blocks, pruningSurvivors);
            markSurvivors(
                blocks,
                filterRowGroups(ROW_GROUP_FILTER_LEVELS_STATISTICS_ONLY, recordFilter, statsCandidates, reader),
                statsSurvivors
            );
            dictUseful = new boolean[blocks.size()];
            bloomUseful = new boolean[blocks.size()];
            dictionaryColumns = new ArrayList<>(Collections.nCopies(blocks.size(), Set.<String>of()));
            FilterLevelUsefulness.fill(filterPredicate, blocks, statsSurvivors, dictUseful, bloomUseful, dictionaryColumns);
            long fs = fullFooter.footerStart();
            var cands = fs > 0L
                ? ParquetBloomProbe.extractCandidates(pushedExpressions, reader.getFileMetaData().getSchema(), declaredDateFormats)
                : List.<ParquetBloomProbe.Candidate>of();
            selectiveBloom = cands.isEmpty() ? null : new ParquetBloomProbe.Request(cands, filterPredicate, fs);
        }
        // String predicates that are not a FilterPredicate (and StartsWith, whose range AND is not
        // tested per dictionary entry) need their own dictionary pages. Kept off DictionaryPruning's
        // column set: that set is all-or-nothing per group, so a string page that was not fetched
        // would skip the FilterPredicate probe too.
        List<Set<String>> stringColumns = stringProbeColumns(
            blocks,
            fileSchema,
            statsSurvivors != null ? statsSurvivors : pruningSurvivors
        );
        List<Set<String>> fetchDictionaryColumns = dictionaryColumns;
        boolean[] fetchDictUseful = dictUseful;
        if (stringColumns != null && dictionaryColumns != null) {
            fetchDictionaryColumns = new ArrayList<>(blocks.size());
            fetchDictUseful = Arrays.copyOf(dictUseful, dictUseful.length);
            for (int i = 0; i < blocks.size(); i++) {
                Set<String> extra = stringColumns.get(i);
                if (extra.isEmpty()) {
                    fetchDictionaryColumns.add(dictionaryColumns.get(i));
                } else {
                    Set<String> union = new HashSet<>(dictionaryColumns.get(i));
                    union.addAll(extra);
                    fetchDictionaryColumns.add(union);
                    fetchDictUseful[i] = true;
                }
            }
        } else if (stringColumns != null && filterPredicate == null) {
            fetchDictionaryColumns = stringColumns;
            fetchDictUseful = new boolean[blocks.size()];
            for (int i = 0; i < blocks.size(); i++) {
                fetchDictUseful[i] = stringColumns.get(i).isEmpty() == false;
            }
            // Nothing on this path reads a bloom page. A null mask would fetch every predicate column's.
            bloomUseful = new boolean[blocks.size()];
        }
        PreloadedRowGroupMetadata preloadedMetadata = PreloadedRowGroupMetadata.preload(
            reader,
            storageObject,
            predicateColumnPaths,
            indexColumnPaths.columnIndexPaths(),
            indexColumnPaths.offsetIndexPaths(),
            offsetIndexRowGroupLimit,
            blockFactory.breaker(),
            ioWatermark,
            footerBytes,
            QueryAdmission.DEFAULT_ACQUIRE_TIMEOUT_MS,
            externalIoThreads,
            fetchDictUseful,
            bloomUseful,
            fetchDictionaryColumns,
            statsSurvivors != null ? statsSurvivors : pruningSurvivors,
            selectiveBloom
        );
        boolean metadataHandedOff = false;
        try {
            adapter.installPreWarmedChunks(preloadedMetadata.preWarmedChunks());

            boolean[] survivingRowGroups;
            // Dictionary all-match proofs only feed the trivially-passes path, which needs the exact predicate.
            DictionaryPruning.DictionaryAllMatch dictionaryAllMatch = filterPredicate != null
                && allConjunctsExact
                && pushedExpressions != null
                    ? new DictionaryPruning.DictionaryAllMatch(new boolean[blocks.size()], temporalBoundsColumns, nonNegativeLongColumns)
                    : null;
            try {
                survivingRowGroups = computeSurvivingRowGroups(
                    reader,
                    blocks,
                    recordFilter,
                    filterPredicate,
                    predicateColumnPaths,
                    statsSurvivors,
                    dictionaryColumns,
                    pruningSurvivors,
                    preloadedMetadata.preWarmedChunks(),
                    preloadedMetadata,
                    fileLocation,
                    counters,
                    false,
                    fileSchema,
                    pushedExpressions,
                    stringColumns,
                    dictionaryAllMatch
                );
                if (counters != null && survivingRowGroups != null) {
                    for (boolean kept : survivingRowGroups) {
                        counters.addRowGroupFiltered(kept);
                    }
                }
            } finally {
                // Detach the pre-warmed chunks from the adapter so subsequent reads on any
                // WindowedSeekableInputStream skip the cache lookup. Then release the raw
                // dictionary/bloom buffers: the data path uses ColumnChunkPrefetcher, not these
                // chunks, and holding them would pin untracked forceAdd bytes until iterator
                // end while the driver waits for tickets. Parsed column
                // and offset indexes stay on preloadedMetadata for the iterator.
                adapter.installPreWarmedChunks(null);
                // Optimized path only. Drop the open-time sliding window before ticket admission.
                // The iterator reads through ColumnChunkPrefetcher, not the reader stream; the
                // window would otherwise stay charged to the node byte budget while the driver
                // waits for tickets. Also runs when there is no record filter:
                // unfiltered LIMIT sequential OffsetIndex reads can allocate the same window.
                // Do not call this on the row-based reader: it still reads through the stream.
                adapter.releaseIdleWindows();
                preloadedMetadata.releaseRawBuffers();
            }

            RowRanges[] allRowRanges = null;
            if (pageRangeFilterActive) {
                if (counters != null) {
                    counters.markPageIndexUsed();
                }
                allRowRanges = new RowRanges[blocks.size()];
                long rowsInKept = 0;
                long rowsAfter = 0;
                for (int i = 0; i < blocks.size(); i++) {
                    // Row groups dropped by stats/dictionary/bloom filters will never be opened by
                    // the iterator, so there is no need to compute their column-index row ranges.
                    if (survivingRowGroups != null && survivingRowGroups[i] == false) {
                        continue;
                    }
                    long rgRows = blocks.get(i).getRowCount();
                    rowsInKept += rgRows;
                    allRowRanges[i] = ColumnIndexRowRangesComputer.compute(filterPredicate, preloadedMetadata, i, rgRows);
                    rowsAfter += allRowRanges[i] != null ? allRowRanges[i].selectedRowCount() : rgRows;
                }
                if (counters != null) {
                    counters.addPageIndexRows(rowsInKept, rowsAfter);
                }
            }

            // The iterator owns the late-mat decision: it gates on the structural prerequisite
            // hasProjectionOnlyColumns (nothing to defer-decode otherwise) and gates the more expensive
            // two-phase prefetch on its own predicate-byte-ratio threshold (see
            // {@link OptimizedParquetColumnIterator#shouldUseTwoPhase} /
            // {@link OptimizedParquetColumnIterator#TWO_PHASE_PREDICATE_BYTE_RATIO_THRESHOLD}). A second
            // file-level byte-ratio gate here was a leftover from the Pushability.RECHECK era when every
            // surviving row paid the predicate cost twice (once in late-mat, once again in FilterExec).
            // With WildcardLike now pushed as Pushability.YES, FilterExec is dropped for that conjunct,
            // so suppressing late-mat at the file level would leak unfiltered rows past the source.
            if (pushedExpressions != null) {
                if (counters != null) {
                    counters.markLateMaterializationUsed();
                }
            }

            // Reuse the FilterPredicate already resolved at the file level so the trivially-passes
            // guard sees the same predicate that drove row-group pruning and column-index RowRanges.
            // Only pass it through when late materialization is actually active; otherwise the
            // iterator has no use for it.
            //
            // Additionally require allConjunctsExact so any untranslatable YES conjunct, any residual
            // RECHECK or pruning-bound conjunct, or any unmodeled decode coercion disables the
            // shortcut: bypassing late materialization would otherwise leak rows or coerce projected
            // columns before residual filtering can reject them.
            //
            // DO NOT REMOVE the allConjunctsExact check — it is load-bearing both for
            // YES-pushed predicates without a FilterPredicate translation and for RECHECK or
            // pruning-bound conjuncts whose residual evaluation would reject rows before projected
            // columns are coerced.
            FilterPredicate triviallyPassesPredicate = filterPredicate != null && allConjunctsExact ? filterPredicate : null;
            Set<ColumnPath> triviallyPassesTemporalBounds = triviallyPassesPredicate != null ? temporalBoundsColumns : Set.of();
            Set<ColumnPath> triviallyPassesNonNegativeLongs = triviallyPassesPredicate != null ? nonNegativeLongColumns : Set.of();

            OptimizedParquetColumnIterator iterator = new OptimizedParquetColumnIterator(
                reader,
                projectedSchema,
                projectedAttributes,
                batchSize,
                blockFactory,
                rowLimit,
                createdBy,
                // Messages and logs are the only readers of the iterator's location, so it is redacted here.
                safeObjectName(storageObject.path()),
                columnInfos,
                resolvedExpansion.plan(),
                preloadedMetadata,
                storageObject,
                adapter,
                allRowRanges,
                survivingRowGroups,
                rowGroupFirstRowGlobalOverride,
                codecFactory,
                pushedExpressions,
                triviallyPassesPredicate,
                triviallyPassesTemporalBounds,
                triviallyPassesNonNegativeLongs,
                dictionaryAllMatch != null ? dictionaryAllMatch.groups() : null,
                this,
                fullFooter.metadata(),
                dynamicThreshold,
                resolveDynamicThresholdColumn(fileSchema, dynamicThreshold),
                counters,
                errorPolicy,
                warningSink,
                sharedErrorBudget
            );
            // Constructor succeeded — iterator now owns preloadedMetadata. Set the flag after
            // construction so that a throw inside the constructor does not suppress cleanup.
            metadataHandedOff = true;
            if (warningSink != null && absentColumnWarnings.length > 0) {
                return new DeferredWarnProducer(iterator, absentColumnWarnings, warningSink);
            }
            return iterator;
        } finally {
            if (metadataHandedOff == false) {
                preloadedMetadata.close();
            }
        }
    }

    /**
     * The dot-string column paths whose ColumnIndex / OffsetIndex should be prefetched. A
     * {@code null} set means "unrestricted" — fetch the index for every column (legacy behavior).
     */
    record IndexColumnPaths(Set<String> columnIndexPaths, Set<String> offsetIndexPaths) {}

    /**
     * Restricts page-index prefetch to the columns a plan actually consumes, so a full scan does not
     * pay for ColumnIndex/OffsetIndex bytes nothing reads. Index ranges are only used when a Parquet
     * {@link FilterPredicate} narrows page ranges ({@code pageRangeColumnPaths}), for the
     * dynamic-threshold sort column, for late-materialization clipping ({@code lateMaterializationActive}),
     * or for unfiltered {@code LIMIT} (OffsetIndex on projected columns so the first-window prefix
     * can skip unread pages). Returns {@code null} sets (unrestricted, legacy behavior) when a filter
     * is active but its predicate columns can't be enumerated ({@code predicateColumnPaths == null}).
     * {@code unfilteredLimitBudget} is the unfiltered-LIMIT row budget; callers must pass
     * {@link FormatReader#NO_LIMIT} for filtered, late-mat, and TopN limits so this does not fetch
     * OffsetIndex bytes nothing reads.
     */
    static IndexColumnPaths computeIndexColumnPaths(
        boolean filteringRequired,
        @Nullable Set<String> pageRangeColumnPaths,
        boolean lateMaterializationActive,
        @Nullable Set<String> predicateColumnPaths,
        @Nullable String thresholdColumn,
        MessageType projectedSchema,
        int unfilteredLimitBudget
    ) {
        if (filteringRequired && predicateColumnPaths == null) {
            return new IndexColumnPaths(null, null);
        }
        Set<String> columnIndexPaths = new HashSet<>();
        Set<String> offsetIndexPaths = new HashSet<>();
        boolean pageRangeFilterActive = pageRangeColumnPaths != null && pageRangeColumnPaths.isEmpty() == false;
        if (pageRangeFilterActive) {
            columnIndexPaths.addAll(pageRangeColumnPaths);
            offsetIndexPaths.addAll(pageRangeColumnPaths);
        }
        if (thresholdColumn != null) {
            columnIndexPaths.add(thresholdColumn);
            offsetIndexPaths.add(thresholdColumn);
        }
        // Unfiltered LIMIT: OffsetIndex only (ColumnIndex min/max is unused). The caller must
        // pass NO_LIMIT when the budget is a filtered / late-mat / TopN limit — those paths
        // must not fetch OffsetIndex bytes nothing reads. The row-group cap is applied at
        // preload time; this only names the projected columns.
        if (pageRangeFilterActive || unfilteredLimitBudget != NO_LIMIT) {
            for (ColumnDescriptor descriptor : projectedSchema.getColumns()) {
                offsetIndexPaths.add(String.join(".", descriptor.getPath()));
            }
        } else if (filteringRequired && lateMaterializationActive) {
            // Two-phase late materialization clips/skips projection-only pages via OffsetIndex even
            // when the filter cannot narrow page ranges via ColumnIndex (e.g. standalone IP/CIDR
            // UDPs). Predicate columns still skip OffsetIndex here (omitted dict offsets use
            // needOiForOmittedDict in PreloadedRowGroupMetadata).
            for (ColumnDescriptor descriptor : projectedSchema.getColumns()) {
                String path = String.join(".", descriptor.getPath());
                if (predicateColumnPaths.contains(path) == false) {
                    offsetIndexPaths.add(path);
                }
            }
        }
        return new IndexColumnPaths(columnIndexPaths, offsetIndexPaths);
    }

    /**
     * Unfiltered {@code LIMIT}: a remaining row budget with no record filter, no FilterPredicate
     * page ranges, no late materialization, no dynamic-threshold TopN, and no row dropping. Only
     * then may source row counts stand in for survivor counts (stop later groups, prefix-clip the
     * first window).
     * <p>
     * {@code rowDropping} is the {@code error_mode: skip_row} arm of that same condition: a batch
     * whose declared-type coercion fails emits fewer rows than it decoded, so a window clipped to
     * the first {@code LIMIT} <em>source</em> rows can come up short and the rows that would have
     * made up the difference are never read — {@code LIMIT 2} over {@code bad, good, good} returns
     * one row. It differs from the other four in that it shrinks the batch after decode rather than
     * before it, but the consequence for this substitution is identical, so it disqualifies the
     * optimisation the same way.
     */
    static boolean unfilteredLimit(
        int rowLimit,
        boolean filteringRequired,
        boolean pageRangeFilterActive,
        boolean lateMaterializationActive,
        boolean dynamicThresholdActive,
        boolean rowDropping
    ) {
        return rowLimit != NO_LIMIT
            && filteringRequired == false
            && pageRangeFilterActive == false
            && lateMaterializationActive == false
            && dynamicThresholdActive == false
            && rowDropping == false;
    }

    /**
     * Fewest leading row groups whose {@code rowCount} sum covers {@code rowLimit}. Used to bound
     * OffsetIndex preload for unfiltered LIMIT so a multi-thousand-group file does not fetch every
     * group's page index for {@code LIMIT 1}. {@link FormatReader#NO_LIMIT} returns {@code blocks.size()}.
     */
    static int coveringRowGroupLimit(List<BlockMetaData> blocks, int rowLimit) {
        return coveringRowGroupLimit(blocks, null, rowLimit);
    }

    static int coveringRowGroupLimit(List<BlockMetaData> blocks, @Nullable boolean[] rowGroupMask, int rowLimit) {
        if (rowLimit == NO_LIMIT) {
            return blocks.size();
        }
        if (rowLimit <= 0) {
            return 0;
        }
        long rows = 0;
        for (int i = 0; i < blocks.size(); i++) {
            if (rowGroupMask != null && rowGroupMask[i] == false) {
                continue;
            }
            rows += blocks.get(i).getRowCount();
            if (rows >= rowLimit) {
                return i + 1;
            }
        }
        return blocks.size();
    }

    /**
     * A dotted path this read uses (projected, filtered or sorted on) that two leaves share, like {@code s -> "x.y"} and
     * {@code s -> x -> y}. The optimized read keys leaves, their page indexes and stats by that path, so it would mix them up.
     */
    @Nullable
    private String sharedReadPath(MessageType schema, @Nullable List<String> projectedColumns) {
        // Only an unfiltered read of no column takes the count-only path; a filtered one reads them all (buildProjectedAttributes).
        boolean filtered = pushedExpressions != null || FilterCompat.isFilteringRequired(pushedFilter);
        if (projectedColumns == null || (projectedColumns.isEmpty() && filtered)) {
            return ExpansionPlan.sharedPath(schema.getColumns(), path -> true);
        }
        Set<String> used = new HashSet<>(projectedColumns);
        if (pushedExpressions != null) {
            used.addAll(pushedExpressions.predicateColumnNames());
        }
        if (dynamicThreshold != null) {
            used.add(dynamicThreshold.columnName());
        }
        // Top-level literal fields (e.g. "a.b" vs struct a -> b) stay unambiguous in the optimized read:
        // ExpansionPlan.findColumn picks the literal column, buildProjectedSchema projects only it, and
        // PreloadedRowGroupMetadata keys ColumnIndex/OffsetIndex by exact ColumnPath (guarding string lookups
        // with schema.containsField). Nested collisions like s -> "x.y" vs s -> x -> y still fall back/refuse.
        return ExpansionPlan.sharedPath(
            schema.getColumns(),
            expansion == null ? path -> used.contains(path) && schema.containsField(path) == false : used::contains
        );
    }

    static ColumnDescriptor resolveDynamicThresholdColumn(MessageType schema, DynamicThreshold dynamicThreshold) {
        if (dynamicThreshold == null) {
            return null;
        }
        String columnName = dynamicThreshold.columnName();
        ColumnDescriptor dottedMatch = null;
        for (ColumnDescriptor descriptor : schema.getColumns()) {
            String[] path = descriptor.getPath();
            if (path.length == 1 && path[0].equals(columnName)) {
                return descriptor;
            }
            if (dottedMatch == null && String.join(".", path).equals(columnName)) {
                dottedMatch = descriptor;
            }
        }
        return dottedMatch;
    }

    /**
     * Computes the per-row-group survival flag using parquet-mr's {@link RowGroupFilter}, which
     * applies row-group level statistics, dictionary, and bloom filters (in that order). Page-level
     * column-index filtering is intentionally excluded — the optimized iterator handles that itself
     * via the {@link RowRanges} path. Returns {@code null} when no filter is set. When
     * {@code statsSurvivors} is given, STATISTICS is not evaluated again here.
     * <p>
     * BLOOMFILTER runs only when every bloom page it would read was pre-warmed (see
     * {@link #bloomFilterLevelApplies}). parquet-mr reads those pages through the reader's
     * synchronous stream, and on remote storage a miss there costs one blocking window-sized
     * range GET per row group. Skipping a level only widens the survivor set; the pushed
     * predicate is still applied per row.
     *
     * <p>The DICTIONARY level reads only the columns in {@code dictionaryColumns} (or, when that
     * list is null, the columns {@link DictionaryPruning#columns} selects). An equality or a small
     * {@code IN} scans the dictionary bytes; every other shape uses parquet-mr's {@code DictionaryFilter}.
     * The probed columns include a large dictionary and a range
     * whose min/max does not already decide the leaf. An exact numeric bound that already
     * matches, and a bound that contains every value, are left unread. Preload fetched the same
     * pages. On the pushed-expressions path a column that
     * was not pre-warmed is not read synchronously. The legacy path ({@code predicateColumnPaths}
     * null) still may: nothing was pre-warmed, and a synchronous read is how that path has always
     * applied the dictionary level.
     *
     * @param predicateColumnPaths dot-string paths of the pushed predicate's columns, or {@code null}
     *                             on the legacy {@code FilterPredicateCompat} path
     * @param statsSurvivors       groups that survived the footer STATISTICS pass already run at open, or
     *                             {@code null} to run STATISTICS here
     * @param dictionaryColumns    per-row-group probe columns, or {@code null} to select them here
     * @param preWarmedChunks      {@link PreloadedRowGroupMetadata#preWarmedChunks()} for this file
     */
    static boolean[] computeSurvivingRowGroups(
        ParquetFileReader reader,
        List<BlockMetaData> blocks,
        FilterCompat.Filter recordFilter,
        @Nullable FilterPredicate filterPredicate,
        @Nullable Set<String> predicateColumnPaths,
        @Nullable boolean[] statsSurvivors,
        @Nullable List<Set<String>> dictionaryColumns,
        NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmedChunks,
        String fileLocation,
        @Nullable ParquetReaderCounters counters
    ) {
        return computeSurvivingRowGroups(
            reader,
            blocks,
            recordFilter,
            filterPredicate,
            predicateColumnPaths,
            statsSurvivors,
            dictionaryColumns,
            null,
            preWarmedChunks,
            null,
            fileLocation,
            counters,
            true,
            reader.getFileMetaData().getSchema(),
            null,
            null,
            null
        );
    }

    @Nullable
    private static boolean[] computePruningSurvivors(
        ParquetFileReader reader,
        List<BlockMetaData> blocks,
        @Nullable FilterPredicate pruningPredicate
    ) {
        if (pruningPredicate == null) {
            return null;
        }
        boolean[] pruningSurvivors = new boolean[blocks.size()];
        markSurvivors(
            blocks,
            filterRowGroups(ROW_GROUP_FILTER_LEVELS_STATISTICS_ONLY, FilterCompat.get(pruningPredicate), blocks, reader),
            pruningSurvivors
        );
        return pruningSurvivors;
    }

    private static List<BlockMetaData> filterBlocksByMask(List<BlockMetaData> blocks, @Nullable boolean[] rowGroupMask) {
        if (rowGroupMask == null) {
            return blocks;
        }
        List<BlockMetaData> candidates = new ArrayList<>(blocks.size());
        for (int i = 0; i < blocks.size(); i++) {
            if (rowGroupMask[i]) {
                candidates.add(blocks.get(i));
            }
        }
        return candidates;
    }

    private static boolean[] computeSurvivingRowGroups(
        ParquetFileReader reader,
        List<BlockMetaData> blocks,
        FilterCompat.Filter recordFilter,
        @Nullable FilterPredicate filterPredicate,
        @Nullable Set<String> predicateColumnPaths,
        @Nullable boolean[] statsSurvivors,
        @Nullable List<Set<String>> dictionaryColumns,
        @Nullable boolean[] pruningSurvivors,
        NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmedChunks,
        @Nullable PreloadedRowGroupMetadata preloadedMetadata,
        String fileLocation,
        @Nullable ParquetReaderCounters counters,
        boolean recordRowGroupFiltered,
        MessageType fileSchema,
        @Nullable ParquetPushedExpressions pushedExpressions,
        @Nullable List<Set<String>> stringColumns,
        @Nullable DictionaryPruning.DictionaryAllMatch dictionaryAllMatch
    ) {
        if (FilterCompat.isFilteringRequired(recordFilter) == false) {
            return stringDictionarySurvivors(
                reader,
                blocks,
                pruningSurvivors,
                preWarmedChunks,
                recordRowGroupFiltered ? counters : null,
                fileSchema,
                pushedExpressions,
                stringColumns
            );
        }
        if (filterPredicate == null) {
            // Legacy FilterCompat only. Pushed expressions set the record filter to NOOP when they
            // do not translate, so a string probe never arrives here.
            return computeSurvivingRowGroupsWithoutPredicate(
                reader,
                blocks,
                recordFilter,
                predicateColumnPaths,
                pruningSurvivors,
                preWarmedChunks,
                fileLocation,
                counters,
                recordRowGroupFiltered
            );
        }
        // Statistics and bloom still go through RowGroupFilter. Dictionary probing is separate so a
        // range column is not fetched or decoded just because another column can prune.
        boolean[] flags = new boolean[blocks.size()];
        int bloomSkipped = 0;
        if (statsSurvivors != null) {
            assert predicateColumnPaths != null : "statistics survivors are only seeded on the pushed-predicate path";
            List<BlockMetaData> bloomCandidates = new ArrayList<>(blocks.size());
            for (int i = 0; i < blocks.size(); i++) {
                if (statsSurvivors[i] == false || (pruningSurvivors != null && pruningSurvivors[i] == false)) {
                    bloomSkipped++;
                    continue;
                }
                BlockMetaData block = blocks.get(i);
                if (bloomFilterLevelApplies(block, predicateColumnPaths, preWarmedChunks)) {
                    bloomCandidates.add(block);
                } else {
                    ProbeResult selective = preloadedMetadata == null
                        ? ProbeResult.NOT_APPLICABLE
                        : preloadedMetadata.selectiveBloomResult(i);
                    if (selective == ProbeResult.NOT_APPLICABLE) {
                        flags[i] = true;
                        bloomSkipped++;
                    } else {
                        flags[i] = selective != ProbeResult.DEFINITE_MISS;
                    }
                }
            }
            markSurvivors(blocks, filterRowGroups(ROW_GROUP_FILTER_LEVELS_BLOOM_ONLY, recordFilter, bloomCandidates, reader), flags);
        } else {
            List<BlockMetaData> withBloom = new ArrayList<>(blocks.size());
            List<BlockMetaData> statsOnly = new ArrayList<>();
            for (int i = 0; i < blocks.size(); i++) {
                if (pruningSurvivors != null && pruningSurvivors[i] == false) {
                    continue;
                }
                BlockMetaData block = blocks.get(i);
                if (predicateColumnPaths == null || bloomFilterLevelApplies(block, predicateColumnPaths, preWarmedChunks)) {
                    withBloom.add(block);
                } else {
                    statsOnly.add(block);
                }
            }
            markSurvivors(blocks, filterRowGroups(ROW_GROUP_FILTER_LEVELS_WITHOUT_DICTIONARY, recordFilter, withBloom, reader), flags);
            markSurvivors(blocks, filterRowGroups(ROW_GROUP_FILTER_LEVELS_STATISTICS_ONLY, recordFilter, statsOnly, reader), flags);
            bloomSkipped = statsOnly.size();
        }
        // Legacy FilterPredicateCompat has no pre-warm and is allowed the synchronous dictionary read.
        boolean allowSyncDictionaryRead = predicateColumnPaths == null;
        int dictionarySkipped = 0;
        for (int i = 0; i < blocks.size(); i++) {
            // Statistics or bloom already rejected the group, so the probe does not run. Count that
            // before columns: a statistics miss is an empty set on the pushed path, and can still
            // name a column on the legacy path (a plain range under AND). A group the probe itself
            // drops is not counted. flags[i] is still true here.
            if (flags[i] == false) {
                dictionarySkipped++;
                continue;
            }
            Set<String> probeColumns = dictionaryColumns != null
                ? dictionaryColumns.get(i)
                : DictionaryPruning.columns(filterPredicate, blocks.get(i));
            boolean preWarmed = probeColumns.isEmpty() == false
                && dictionaryFilterLevelApplies(blocks.get(i), probeColumns, preWarmedChunks);
            boolean runProbe = probeColumns.isEmpty() == false && (preWarmed || allowSyncDictionaryRead);
            if (runProbe == false) {
                dictionarySkipped++;
                continue;
            }
            try (DictionaryPageReadStore dictionaries = reader.getDictionaryReader(blocks.get(i))) {
                if (DictionaryPruning.canDrop(filterPredicate, blocks.get(i), dictionaries)) {
                    flags[i] = false;
                } else if (dictionaryAllMatch != null) {
                    // Same pages, already read: proving every row matches costs no further GET.
                    dictionaryAllMatch.groups()[i] = DictionaryPruning.allMatch(
                        filterPredicate,
                        blocks.get(i),
                        probeColumns,
                        dictionaryAllMatch,
                        dictionaries
                    );
                }
            }
        }
        dropStringDictionaryMisses(flags, reader, blocks, preWarmedChunks, fileSchema, pushedExpressions, stringColumns);
        if (dictionarySkipped > 0) {
            logger.debug(
                "Skipped DICTIONARY row-group filtering for [{}] of [{}] row groups in [{}]",
                dictionarySkipped,
                blocks.size(),
                fileLocation
            );
        }
        if (bloomSkipped > 0) {
            logger.debug(
                "Skipped BLOOMFILTER row-group filtering for [{}] of [{}] row groups in [{}]: "
                    + "rejected by statistics, or bloom filters of the predicate columns were not pre-warmed",
                bloomSkipped,
                blocks.size(),
                fileLocation
            );
        }
        if (counters != null) {
            if (recordRowGroupFiltered) {
                for (int i = 0; i < blocks.size(); i++) {
                    counters.addRowGroupFiltered(flags[i]);
                }
            }
            counters.addRowGroupsDictionaryFilterSkipped(dictionarySkipped);
            counters.addRowGroupsBloomFilterSkipped(bloomSkipped);
        }
        return flags;
    }

    /**
     * No {@link FilterPredicate} to probe. parquet-mr's row-group levels, including DICTIONARY,
     * with the pre-warm gate. Used when filtering is required but the predicate did not translate.
     */
    private static boolean[] computeSurvivingRowGroupsWithoutPredicate(
        ParquetFileReader reader,
        List<BlockMetaData> blocks,
        FilterCompat.Filter recordFilter,
        @Nullable Set<String> predicateColumnPaths,
        @Nullable boolean[] pruningSurvivors,
        NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmedChunks,
        String fileLocation,
        @Nullable ParquetReaderCounters counters,
        boolean recordRowGroupFiltered
    ) {
        List<BlockMetaData> dictAndBloom = new ArrayList<>(blocks.size());
        List<BlockMetaData> bloomOnly = new ArrayList<>();
        List<BlockMetaData> dictOnly = new ArrayList<>();
        List<BlockMetaData> neither = new ArrayList<>();
        for (int i = 0; i < blocks.size(); i++) {
            if (pruningSurvivors != null && pruningSurvivors[i] == false) {
                continue;
            }
            BlockMetaData block = blocks.get(i);
            boolean dict = predicateColumnPaths == null || dictionaryFilterLevelApplies(block, predicateColumnPaths, preWarmedChunks);
            boolean bloom = predicateColumnPaths == null || bloomFilterLevelApplies(block, predicateColumnPaths, preWarmedChunks);
            if (dict && bloom) {
                dictAndBloom.add(block);
            } else if (bloom) {
                bloomOnly.add(block);
            } else if (dict) {
                dictOnly.add(block);
            } else {
                neither.add(block);
            }
        }
        boolean[] flags = new boolean[blocks.size()];
        markSurvivors(blocks, filterRowGroups(ALL_ROW_GROUP_FILTER_LEVELS, recordFilter, dictAndBloom, reader), flags);
        markSurvivors(blocks, filterRowGroups(ROW_GROUP_FILTER_LEVELS_WITHOUT_DICTIONARY, recordFilter, bloomOnly, reader), flags);
        markSurvivors(blocks, filterRowGroups(ROW_GROUP_FILTER_LEVELS_WITHOUT_BLOOM, recordFilter, dictOnly, reader), flags);
        markSurvivors(blocks, filterRowGroups(ROW_GROUP_FILTER_LEVELS_STATISTICS_ONLY, recordFilter, neither, reader), flags);
        int dictionarySkipped = bloomOnly.size() + neither.size();
        int bloomSkipped = dictOnly.size() + neither.size();
        if (dictionarySkipped > 0) {
            logger.debug(
                "Skipped DICTIONARY row-group filtering for [{}] of [{}] row groups in [{}]: "
                    + "dictionary pages of the predicate columns were not pre-warmed",
                dictionarySkipped,
                blocks.size(),
                fileLocation
            );
        }
        if (bloomSkipped > 0) {
            logger.debug(
                "Skipped BLOOMFILTER row-group filtering for [{}] of [{}] row groups in [{}]: "
                    + "rejected by statistics, or bloom filters of the predicate columns were not pre-warmed",
                bloomSkipped,
                blocks.size(),
                fileLocation
            );
        }
        if (counters != null) {
            if (recordRowGroupFiltered) {
                for (int i = 0; i < blocks.size(); i++) {
                    counters.addRowGroupFiltered(flags[i]);
                }
            }
            counters.addRowGroupsDictionaryFilterSkipped(dictionarySkipped);
            counters.addRowGroupsBloomFilterSkipped(bloomSkipped);
        }
        return flags;
    }

    /**
     * Row-group survival when there is no record filter. A string dictionary probe can still drop
     * groups that footer pruning kept; otherwise {@code pruningSurvivors} is returned as is (possibly
     * {@code null}, the iterator's "no filter" signal). {@code counters} is non-null only when this
     * method is to record the per-group counts itself.
     */
    @Nullable
    private static boolean[] stringDictionarySurvivors(
        ParquetFileReader reader,
        List<BlockMetaData> blocks,
        @Nullable boolean[] pruningSurvivors,
        NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmedChunks,
        @Nullable ParquetReaderCounters counters,
        MessageType fileSchema,
        @Nullable ParquetPushedExpressions pushedExpressions,
        @Nullable List<Set<String>> stringColumns
    ) {
        // Null when no group has a probe column. Other files in the same query then report no
        // row-group filter counts; only a file that can drop is counted.
        if (stringColumns == null) {
            return pruningSurvivors;
        }
        boolean[] flags = pruningSurvivors != null ? Arrays.copyOf(pruningSurvivors, pruningSurvivors.length) : new boolean[blocks.size()];
        if (pruningSurvivors == null) {
            Arrays.fill(flags, true);
        }
        dropStringDictionaryMisses(flags, reader, blocks, preWarmedChunks, fileSchema, pushedExpressions, stringColumns);
        if (counters != null) {
            for (boolean kept : flags) {
                counters.addRowGroupFiltered(kept);
            }
        }
        return flags;
    }

    /**
     * Clears groups whose fully dictionary-encoded string column has no matching entry. Groups
     * already rejected are left alone. A page that was not pre-warmed is not read. {@code stringColumns}
     * is the set already chosen for preload, so this does not walk the expression again to decide
     * whether a group has a probe.
     */
    private static void dropStringDictionaryMisses(
        boolean[] flags,
        ParquetFileReader reader,
        List<BlockMetaData> blocks,
        NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmedChunks,
        MessageType fileSchema,
        @Nullable ParquetPushedExpressions pushedExpressions,
        @Nullable List<Set<String>> stringColumns
    ) {
        if (pushedExpressions == null || stringColumns == null) {
            return;
        }
        for (int i = 0; i < blocks.size(); i++) {
            if (flags[i] == false || stringColumns.get(i).isEmpty()) {
                continue;
            }
            final int group = i;
            try (DictionaryPageReadStore dictionaries = reader.getDictionaryReader(blocks.get(group))) {
                if (StringDictionaryPruning.canDrop(pushedExpressions, fileSchema, blocks.get(group), dictionaries, preWarmedChunks)) {
                    flags[group] = false;
                }
            } catch (RuntimeException e) {
                logger.debug(() -> Strings.format("string dictionary probe failed for row group [%s]", group), e);
            }
        }
    }

    @Nullable
    private List<Set<String>> stringProbeColumns(List<BlockMetaData> blocks, MessageType fileSchema, @Nullable boolean[] survivors) {
        if (pushedExpressions == null) {
            return null;
        }
        List<Set<String>> columns = new ArrayList<>(blocks.size());
        boolean any = false;
        for (int i = 0; i < blocks.size(); i++) {
            Set<String> probed = survivors != null && survivors[i] == false
                ? Set.of()
                : StringDictionaryPruning.columns(pushedExpressions, fileSchema, blocks.get(i));
            if (probed.isEmpty() == false) {
                any = true;
            }
            columns.add(probed);
        }
        return any ? columns : null;
    }

    private static List<BlockMetaData> filterRowGroups(
        List<RowGroupFilter.FilterLevel> levels,
        FilterCompat.Filter recordFilter,
        List<BlockMetaData> blocks,
        ParquetFileReader reader
    ) {
        return blocks.isEmpty() ? List.of() : RowGroupFilter.filterRowGroups(levels, recordFilter, blocks, reader);
    }

    /**
     * Sets {@code flags[i]} for every block of {@code blocks} present in {@code kept}. {@code kept} is
     * a subsequence of {@code blocks} (RowGroupFilter preserves order), so identity-comparing with
     * one forward cursor maps each survivor to its ordinal without relying on {@code equals()}.
     */
    private static void markSurvivors(List<BlockMetaData> blocks, List<BlockMetaData> kept, boolean[] flags) {
        int keptIdx = 0;
        for (int i = 0; i < blocks.size() && keptIdx < kept.size(); i++) {
            if (kept.get(keptIdx) == blocks.get(i)) {
                flags[i] = true;
                keptIdx++;
            }
        }
        assert keptIdx == kept.size() : "row-group filter returned a block that is not in the input";
    }

    /**
     * {@code true} when parquet-mr's DICTIONARY row-group filter level can run on {@code block}
     * without touching the reader's synchronous stream, i.e. when every dictionary page it would
     * read is served by a pre-warmed chunk.
     * <p>
     * The read happens in {@code ParquetFileReader#readDictionary}, which seeks to
     * {@link ColumnChunkMetaData#getStartingPos()}. The pre-warm ranges are built as
     * {@code [getStartingPos(), firstDataPage)} by {@link ColumnChunkPrefetcher#dictionaryPageRange},
     * so a chunk covering the starting position covers the whole dictionary page; the lookup is the
     * same {@code floorEntry} that {@code ParquetStorageObjectAdapter} performs when the stream seeks.
     * Columns that are not in the file do not disable the level.
     */
    static boolean dictionaryFilterLevelApplies(
        BlockMetaData block,
        Set<String> predicateColumnPaths,
        NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmedChunks
    ) {
        for (ColumnChunkMetaData col : block.getColumns()) {
            if (predicateColumnPaths.contains(col.getPath().toDotString()) == false || dictionaryFilterReadsDictionary(col) == false) {
                continue;
            }
            if (chunkCovers(preWarmedChunks, col.getStartingPos()) == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * {@code true} when parquet-mr's BLOOMFILTER row-group filter level can run on {@code block}
     * without touching the reader's synchronous stream. Every predicate column with a bloom
     * offset must record a known {@code bloomLength > 0} and have a pre-warmed chunk covering
     * the whole {@code [offset, offset + length)} range. Offset-only coverage is not enough:
     * a coalesced dictionary/index chunk can incidentally contain the offset of an unknown-length
     * bloom, and parquet-mr would then {@code newStream} the rest. Unknown length is never
     * pre-warmed, so this returns {@code false} and the level is dropped. Columns with no bloom
     * do not disable the level.
     * <p>
     * All-or-nothing per row group: one predicate column whose bloom length is unknown (or whose
     * page was not fully pre-warmed) drops BLOOMFILTER for the whole group. That is the
     * no-hidden-GET trade; other columns in the group that have a usable bloom are not consulted
     * either.
     */
    static boolean bloomFilterLevelApplies(
        BlockMetaData block,
        Set<String> predicateColumnPaths,
        NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmedChunks
    ) {
        for (ColumnChunkMetaData col : block.getColumns()) {
            if (predicateColumnPaths.contains(col.getPath().toDotString()) == false) {
                continue;
            }
            long bloomOffset = col.getBloomFilterOffset();
            if (bloomOffset <= 0) {
                continue;
            }
            int bloomLength = col.getBloomFilterLength();
            if (bloomLength <= 0 || chunkCovers(preWarmedChunks, bloomOffset, bloomLength) == false) {
                return false;
            }
        }
        return true;
    }

    private static boolean chunkCovers(NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmedChunks, long pos) {
        return chunkCovers(preWarmedChunks, pos, 1);
    }

    /**
     * {@code true} when one pre-warmed chunk contains {@code [pos, pos + length)}.
     * Bloom pages are a single range, so spanning two chunks is not a cover.
     */
    private static boolean chunkCovers(NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> preWarmedChunks, long pos, int length) {
        return ColumnChunkPrefetcher.findCoveringChunk(preWarmedChunks, pos, length) != null;
    }

    /**
     * Whether parquet-mr's {@code DictionaryFilter} reads the dictionary page of {@code col}. Mirrors
     * its {@code hasNonDictionaryPages} check: a chunk without a dictionary page is never read; with
     * encoding stats, a chunk that has any non-dictionary-encoded data page is answered "might match"
     * without a read; without encoding stats (pre-1.9 writers) the same answer is given unless the
     * encodings set holds nothing but {@code PLAIN_DICTIONARY} and the level encodings, as a V2
     * {@code RLE_DICTIONARY} chunk cannot prove it never fell back to plain.
     */
    static boolean dictionaryFilterReadsDictionary(ColumnChunkMetaData col) {
        if (col.hasDictionaryPage() == false) {
            return false;
        }
        EncodingStats stats = col.getEncodingStats();
        if (stats != null) {
            return stats.hasNonDictionaryEncodedPages() == false;
        }
        Set<Encoding> encodings = new HashSet<>(col.getEncodings());
        if (encodings.remove(Encoding.PLAIN_DICTIONARY) == false) {
            return false;
        }
        encodings.remove(Encoding.RLE);
        encodings.remove(Encoding.BIT_PACKED);
        return encodings.isEmpty();
    }

    /**
     * Refuses what an expanding read would answer wrongly. A name below the list is taken for a field of an element by the
     * name alone, as {@link ExpansionRequest#covers} says: what it means must not change with what a file happens to hold.
     */
    private void checkExpansion(boolean useOptimized, @Nullable List<String> projectedColumns) {
        String list = expansion.column();
        if (useOptimized == false) {
            throw new IllegalStateException("the baseline Parquet iterator cannot expand [" + list + "]");
        }
        if (projectedColumns == null || projectedColumns.contains(list)) {
            throw new IllegalStateException("[" + list + "] is expanded, so it cannot be read as a column");
        }
        for (String name : projectedColumns) {
            if (expansion.covers(name) && expansion.produces(name) == false) {
                throw new IllegalStateException(
                    "[" + name + "] is a field of [" + list + "], which is expanded, and is not one of the fields to read"
                );
            }
        }
        if (pushedExpressions != null) {
            for (String name : pushedExpressions.referencedColumnNames()) {
                if (expansion.covers(name)) {
                    throw new IllegalStateException("a filter on [" + name + "] cannot be pushed to a read that expands [" + list + "]");
                }
            }
        }
        if (pushedFilter instanceof FilterCompat.FilterPredicateCompat parquetFilter) {
            for (ColumnPath column : FilterColumns.of(parquetFilter.getFilterPredicate())) {
                if (expansion.covers(column.toDotString())) {
                    throw new IllegalStateException(
                        "a filter on [" + column.toDotString() + "] cannot be pushed to a read that expands [" + list + "]"
                    );
                }
            }
        } else if (FilterCompat.isFilteringRequired(pushedFilter)) {
            // Its columns cannot be listed, so it cannot be shown to leave the list alone.
            throw new IllegalStateException("a filter that is not a predicate cannot be pushed to a read that expands [" + list + "]");
        }
        if (dynamicThreshold != null) {
            String name = dynamicThreshold.columnName();
            if (expansion.covers(name)) {
                throw new IllegalStateException(
                    "a sort's threshold on [" + name + "] cannot be pushed to a read that expands [" + list + "]"
                );
            }
        }
    }

    /** {@link #buildColumnInfos} for the columns outside the expanded list; a child's slot stays {@code null}. */
    private ColumnInfo[] buildRowColumnInfos(MessageType projectedSchema, List<DatasetField> projectedAttributes) {
        ColumnInfo[] columnInfos = buildColumnInfos(projectedSchema, projectedAttributes, declaredDateFormats);
        for (int slot = 0; slot < columnInfos.length; slot++) {
            if (isExpanded(projectedAttributes.get(slot).name())) {
                columnInfos[slot] = null;
            }
        }
        return columnInfos;
    }

    /**
     * Returns the names of declared columns that are absent from the file (null columnInfo) and
     * warrant an informational warning. Empty array when there is nothing to warn about.
     * Used by {@link DeferredWarnProducer} and {@link ParquetColumnIterator} to defer the warning
     * to the first page produced so that row-group-pruned files (zero rows) do not emit spurious
     * absent-column warnings.
     */
    private static String[] buildAbsentColumnWarnings(List<DatasetField> attributes, ColumnInfo[] columnInfos, Set<String> childrenInFile) {
        List<String> names = null;
        for (int i = 0; i < columnInfos.length; i++) {
            if (columnInfos[i] == null) {
                DatasetField attr = attributes.get(i);
                if (childrenInFile.contains(attr.name())) {
                    continue;
                }
                if (attr.dataType() != DataType.NULL
                    && attr.dataType() != DataType.UNSUPPORTED
                    && ColumnExtractor.ROW_POSITION_COLUMN.equals(attr.name()) == false) {
                    if (names == null) {
                        names = new ArrayList<>();
                    }
                    names.add(attr.name());
                }
            }
        }
        return names != null ? names.toArray(String[]::new) : Strings.EMPTY_ARRAY;
    }

    /**
     * Wraps {@link OptimizedParquetColumnIterator} (which implements both
     * {@link CloseableIterator}{@code <Page>} and {@link ColumnExtractorProducer}) and defers
     * absent-declared-column informational warnings to the first page produced. If the underlying
     * iterator produces no pages (all row groups pruned by predicate statistics), the warning is
     * never emitted — consistent with {@link org.elasticsearch.xpack.esql.datasources.SchemaAdaptingIterator}'s lazy-emit design.
     */
    private static final class DeferredWarnProducer implements CloseableIterator<Page>, ColumnExtractorProducer {
        private final OptimizedParquetColumnIterator delegate;
        @Nullable
        private String[] pendingWarnings;
        @Nullable
        private Consumer<String> pendingSink;

        DeferredWarnProducer(OptimizedParquetColumnIterator delegate, String[] pendingWarnings, Consumer<String> pendingSink) {
            this.delegate = delegate;
            this.pendingWarnings = pendingWarnings;
            this.pendingSink = pendingSink;
        }

        private void emitOnce() {
            Consumer<String> sink = pendingSink;
            if (sink == null) {
                return;
            }
            pendingSink = null;
            String[] names = pendingWarnings;
            pendingWarnings = null;
            for (String name : names) {
                sink.accept(SkipWarnings.absentColumnMessage(name));
            }
        }

        @Override
        public boolean hasNext() {
            return delegate.hasNext();
        }

        @Override
        public Page tryAdvance() {
            Page p = delegate.tryAdvance();
            if (p != null) {
                emitOnce();
            }
            return p;
        }

        @Override
        public Page next() {
            // Build the page first: if delegate.next() throws (e.g. corrupt data, network
            // failure), no data was produced so the absent-column warning would be misleading.
            // Emit only after the page is confirmed — mirrors ParquetColumnIterator's contract.
            Page page = delegate.next();
            try {
                emitOnce();
            } catch (RuntimeException e) {
                page.releaseBlocks();
                throw e;
            }
            return page;
        }

        @Override
        public SubscribableListener<Void> waitForReady() {
            return delegate.waitForReady();
        }

        @Override
        public boolean isExhausted() {
            return delegate.isExhausted();
        }

        @Override
        public void revokeOvershootOnPark() {
            delegate.revokeOvershootOnPark();
        }

        @Override
        public ColumnExtractor createColumnExtractor(@Nullable Consumer<String> driverThreadWarningSink) throws IOException {
            return delegate.createColumnExtractor(driverThreadWarningSink);
        }

        @Override
        public void setExtractorId(int id) {
            delegate.setExtractorId(id);
        }

        @Override
        public void close() throws IOException {
            pendingWarnings = null;
            pendingSink = null;
            delegate.close();
        }
    }

    /** The blocks of {@code page} in {@code outputBlocks} order; the others are released. */
    static Page projectPage(@Nullable Page page, int[] outputBlocks) {
        if (page == null) {
            return null;
        }
        try {
            return page.projectBlocks(outputBlocks);
        } finally {
            page.releaseBlocks();
        }
    }

    /**
     * Wraps a baseline {@link ParquetColumnIterator} to give each output slot its block: a name read once goes to every slot
     * naming it, and trailing predicate-only fallback blocks appended by {@link #buildProjectedAttributes} are released.
     */
    private static final class ProjectedColumnIterator implements CloseableIterator<Page> {
        private final CloseableIterator<Page> delegate;
        private final int[] outputBlocks;

        ProjectedColumnIterator(CloseableIterator<Page> delegate, int[] outputBlocks) {
            this.delegate = delegate;
            this.outputBlocks = outputBlocks;
        }

        @Override
        public boolean hasNext() {
            return delegate.hasNext();
        }

        @Override
        public Page tryAdvance() {
            return projectPage(delegate.tryAdvance(), outputBlocks);
        }

        @Override
        public Page next() {
            return projectPage(delegate.next(), outputBlocks);
        }

        @Override
        public SubscribableListener<Void> waitForReady() {
            return delegate.waitForReady();
        }

        @Override
        public boolean isExhausted() {
            return delegate.isExhausted();
        }

        @Override
        public void revokeOvershootOnPark() {
            delegate.revokeOvershootOnPark();
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }

    @Nullable
    static OptimizedParquetColumnIterator unwrapOpciForTesting(CloseableIterator<Page> iter) {
        if (iter instanceof OptimizedParquetColumnIterator opci) {
            return opci;
        }
        if (iter instanceof DeferredWarnProducer deferred) {
            return deferred.delegate;
        }
        return null;
    }

    /** Formatter-free overload for callers with no declared date formats (tests, extractor paths). */
    static ColumnInfo[] buildColumnInfos(MessageType projectedSchema, List<DatasetField> attributes) {
        return buildColumnInfos(projectedSchema, attributes, Map.of());
    }

    /**
     * Maps each projected attribute to its {@link ColumnInfo}, resolving the name like the projection does
     * ({@link ExpansionPlan#findColumn}), so both pick the same leaf when field names contain dots.
     */
    static ColumnInfo[] buildColumnInfos(MessageType projectedSchema, List<DatasetField> attributes, Map<String, String> dateFormats) {
        ColumnInfo[] columnInfos = new ColumnInfo[attributes.size()];
        for (int i = 0; i < attributes.size(); i++) {
            DatasetField attr = attributes.get(i);
            // Synthetic file-global row position. The iterator fills its slot from the row group
            // index + the per-row position info already in scope on each emit path; there is no
            // Parquet column to bind, so the descriptor stays null.
            if (ColumnExtractor.ROW_POSITION_COLUMN.equals(attr.name())) {
                columnInfos[i] = ColumnInfo.rowPosition();
                continue;
            }
            if (attr.dataType() == DataType.NULL || attr.dataType() == DataType.UNSUPPORTED) {
                continue;
            }
            ColumnDescriptor desc = firstLeaf(projectedSchema, ExpansionPlan.findColumn(projectedSchema, attr.name()));
            if (desc != null) {
                // Declared per-column date format, keyed by the physical name the reader sees (the attribute name at
                // this point). Resolved once per iterator; consumed only by the string->datetime coerced decode.
                String declaredPattern = dateFormats.get(attr.name());
                DateFormatter formatter = declaredPattern != null ? DateFormatter.forPattern(declaredPattern) : null;
                columnInfos[i] = ColumnInfo.of(desc, attr.dataType(), formatter);
            }
        }
        return columnInfos;
    }

    private List<DatasetField> buildProjectedAttributes(
        List<String> projectedColumns,
        List<DatasetField> fileAttributes,
        MessageType fileSchema,
        boolean inferredAttributes
    ) {
        // Without columns an expanding read still gives rows, so it reads none rather than all.
        if ((projectedColumns == null || (projectedColumns.isEmpty() && expansion == null))
            && (pushedExpressions == null || inferredAttributes)) {
            return fileAttributes;
        }
        Map<String, DatasetField> attributeMap = new HashMap<>();
        for (DatasetField attr : fileAttributes) {
            attributeMap.put(attr.name(), attr);
        }
        if (expansion != null) {
            attributeMap.putAll(expansion.children());
        }
        List<DatasetField> result = new ArrayList<>();
        Set<String> included = new HashSet<>();
        if (projectedColumns == null || (projectedColumns.isEmpty() && expansion == null)) {
            for (DatasetField attr : fileAttributes) {
                result.add(attr);
                included.add(attr.name());
            }
        } else {
            included.addAll(projectedColumns);
            for (String columnName : projectedColumns) {
                DatasetField attr = attributeMap.get(columnName);
                if (inferredAttributes) {
                    DatasetField resolved = resolveInferredAttribute(fileSchema, columnName);
                    if (resolved != null) {
                        attr = resolved;
                    }
                }
                if (attr == null) {
                    // The deferred-extraction synthetic column has no presence in the file's schema;
                    // the iterator materialises it. We must give it a real {@link DataType#LONG} so
                    // {@link #buildColumnInfos} routes it to {@link ColumnInfo#rowPosition()} instead
                    // of skipping it as an absent column. The row-position column is always materialised
                    // (non-nullable); an absent file column is always null at runtime (nullable).
                    boolean isRowPosition = ColumnExtractor.ROW_POSITION_COLUMN.equals(columnName);
                    DataType type = isRowPosition ? DataType.LONG : DataType.NULL;
                    attr = DatasetField.value(columnName, type, isRowPosition == false);
                }
                result.add(attr);
            }
        }
        if (pushedExpressions != null) {
            Map<String, DataType> predTypes = pushedExpressions.predicateColumnTypes();
            for (Map.Entry<String, DataType> entry : predTypes.entrySet()) {
                String predCol = entry.getKey();
                if (included.contains(predCol) == false) {
                    DatasetField attr = attributeMap.get(predCol);
                    if (attr == null && inferredAttributes == false) {
                        // Resolve directly against fileSchema with literal-name-wins precedence at every level
                        // (matching buildProjectedSchema / resolveFieldType via ExpansionPlan#findColumn) rather
                        // than walking the whole footer last-wins, and preserve the predicate's planned DataType
                        // so a widened predicate (e.g. LONG x >= 2147483648L over physical INT32 x) is decoded
                        // at the predicate's type instead of narrowing back to INT32.
                        attr = resolveLeafFallbackField(fileSchema, predCol, entry.getValue());
                    }
                    if (attr != null) {
                        result.add(attr);
                        included.add(predCol);
                    }
                }
            }
        }
        return result;
    }

    private static MessageType buildProjectedSchema(
        MessageType fullSchema,
        List<DatasetField> projectedAttributes,
        @Nullable ExpansionPlan expansionPlan
    ) {
        // Resolve each attribute to its schema path (field names may contain dots at any level; see
        // ExpansionPlan#findColumn). Each entry maps the resolved top-level field name -> ordered,
        // deduplicated child paths (each the fields below that top-level field; empty for a top-level column).
        Map<String, LinkedHashMap<List<String>, Boolean>> topLevelToChildPaths = new LinkedHashMap<>();
        for (DatasetField attr : projectedAttributes) {
            String[] path = ExpansionPlan.findColumn(fullSchema, attr.name());
            if (path != null) {
                topLevelToChildPaths.computeIfAbsent(path[0], k -> new LinkedHashMap<>())
                    .put(List.of(Arrays.copyOfRange(path, 1, path.length)), Boolean.TRUE);
            }
        }
        if (expansionPlan != null) {
            for (ColumnDescriptor leaf : expansionPlan.leaves()) {
                List<String> path = List.of(leaf.getPath());
                topLevelToChildPaths.computeIfAbsent(path.getFirst(), k -> new LinkedHashMap<>())
                    .put(path.subList(1, path.size()), Boolean.TRUE);
            }
        }
        List<Type> projectedFields = new ArrayList<>();
        for (Map.Entry<String, LinkedHashMap<List<String>, Boolean>> entry : topLevelToChildPaths.entrySet()) {
            Type field = fullSchema.getType(entry.getKey());
            // A top-level column (List.of()) reads the whole field.
            if (entry.getValue().containsKey(List.<String>of())) {
                projectedFields.add(field);
                continue;
            }
            if (field.isPrimitive()) {
                projectedFields.add(field);
                continue;
            }
            Type subset = buildSubsetGroup(field.asGroupType(), new ArrayList<>(entry.getValue().keySet()));
            projectedFields.add(subset != null ? subset : field);
        }
        // Parquet requires at least one field; fall back to full schema when none match
        if (projectedFields.isEmpty()) {
            return fullSchema;
        }
        return new MessageType(fullSchema.getName(), projectedFields);
    }

    /**
     * The leaf at {@code fieldPath}, or the first one below it for a group (answers.text -> answers.text.list.element);
     * {@code null} for a {@code null} path.
     */
    private static ColumnDescriptor firstLeaf(MessageType schema, @Nullable String[] fieldPath) {
        if (fieldPath == null) {
            return null;
        }
        List<String> path = new ArrayList<>(Arrays.asList(fieldPath));
        Type type = schema.getType(fieldPath);
        while (type.isPrimitive() == false) {
            GroupType group = type.asGroupType();
            if (group.getFieldCount() == 0) {
                return null;
            }
            type = group.getType(0);
            path.add(type.getName());
        }
        return schema.getColumnDescription(path.toArray(String[]::new));
    }

    /**
     * Whether reads bind another field under this leaf's column name ({@link #logicalLeafName}), like {@code x -> y} next to
     * {@code "x.y"}: its stats would fold into that column's. A leaf that is not shadowed is the bound field or below it.
     */
    private static boolean isShadowedLeaf(MessageType schema, String[] path) {
        String[] bound = ExpansionPlan.findColumn(schema, logicalLeafName(schema, path));
        return bound != null && (bound.length > path.length || Arrays.equals(bound, 0, bound.length, path, 0, bound.length) == false);
    }

    /**
     * Returns the dotted attribute name at which the schema flattener ({@link #collectAttributes})
     * would surface the leaf reached by {@code descriptorPath}. It walks {@code schema} following
     * the descriptor's path segments and stops at the first enclosing {@code LIST}/{@code MAP}/
     * {@code VARIANT} group, returning that group's dotted path — because the flattener emits each
     * of those at its own dotted path and does not descend into it, whether the children are a
     * synthetic repetition wrapper (e.g. the {@code list.element} or {@code bag.array_element}
     * suffix) or the Variant encoding's internals ({@code metadata}/{@code value}/
     * {@code typed_value.*}). For a leaf reached only through plain {@code STRUCT} groups the full
     * descriptor path is returned unchanged.
     * <p>
     * This is the invariant that lets the statistics producers publish a {@code struct<list<...>>} leaf
     * under the attribute name ({@code answers.text}) rather than the raw descriptor path
     * ({@code answers.text.list.element}), which the planner would never look up. Being driven off the
     * schema's logical annotations rather than a fixed suffix count keeps it correct across 2-level and
     * 3-level {@code LIST} encodings and non-standard element/wrapper names.
     */
    static String logicalLeafName(GroupType schema, String[] descriptorPath) {
        StringBuilder name = new StringBuilder();
        Type current = schema;
        for (String segment : descriptorPath) {
            // The descriptor path is always resolvable within the schema it came from, so every
            // intermediate node is a group and getType() never throws here.
            Type child = current.asGroupType().getType(segment);
            if (name.length() > 0) {
                name.append('.');
            }
            name.append(segment);
            if (child.isPrimitive() == false) {
                LogicalTypeAnnotation logical = child.asGroupType().getLogicalTypeAnnotation();
                if (logical instanceof LogicalTypeAnnotation.ListLogicalTypeAnnotation
                    || logical instanceof LogicalTypeAnnotation.MapLogicalTypeAnnotation
                    || logical instanceof LogicalTypeAnnotation.VariantLogicalTypeAnnotation) {
                    return name.toString();
                }
            }
            current = child;
        }
        return name.toString();
    }

    /**
     * Single source of truth for "this leaf is multivalue": a positive max repetition level means the
     * leaf sits under at least one repeated (LIST) group. The statistics producers use this to
     * withhold the null count (so a stats-based {@code rowCount - nullCount} count, wrong for a leaf
     * with several values per row, cannot be pushed down). A {@code null} descriptor (path not in the
     * schema) is treated as not repeated.
     */
    private static boolean isRepeatedLeaf(ColumnDescriptor desc) {
        return desc != null && desc.getMaxRepetitionLevel() > 0;
    }

    /**
     * Whether the leaf reached by {@code descriptorPath} sits under a {@code MAP} or {@code VARIANT} group at
     * any depth. Both are groups whose several physical leaves {@link #logicalLeafName} collapses onto the
     * group's single dotted name, and both resolve to {@link DataType#UNSUPPORTED} downstream — so their
     * footer statistics are never consumed, and folding them is actively harmful in two ways:
     * <ul>
     *   <li>{@link #buildRowGroupStats} has no UNSUPPORTED filter, so it would {@code put} folded,
     *       last-writer-wins min/max/null_count/size_bytes under the group's name into every split's
     *       serialized statistics — wrong values a planner would then push down. This bites even when the
     *       leaves happen to be homogeneously typed (an unshredded VARIANT is all BINARY).</li>
     *   <li>{@link #extractStatistics} folds before its UNSUPPORTED publish filter, so differently typed
     *       leaf extrema reach {@link #compareStatExtremum} — a {@code String} MAP key against a
     *       {@code Long} MAP value, or a VARIANT's BINARY {@code metadata} against a shredded INT32
     *       {@code typed_value}. That trips the last-resort net there (an assertion under {@code -ea},
     *       a meaningless {@code 0} otherwise).</li>
     * </ul>
     * Driven off the schema's logical annotation (like {@link #logicalLeafName}) rather than a name or depth
     * heuristic, so it covers every shape at any depth: {@code struct<map>}, {@code map<string,list>},
     * {@code map<string,struct>}, and both unshredded and shredded VARIANT.
     */
    static boolean isMapOrVariantDescendedLeaf(GroupType schema, String[] descriptorPath) {
        Type current = schema;
        for (String segment : descriptorPath) {
            // The descriptor path is always resolvable within the schema it came from, so every
            // intermediate node is a group and getType() never throws here.
            Type child = current.asGroupType().getType(segment);
            if (child.isPrimitive() == false) {
                LogicalTypeAnnotation logical = child.asGroupType().getLogicalTypeAnnotation();
                if (logical instanceof LogicalTypeAnnotation.MapLogicalTypeAnnotation
                    || logical instanceof LogicalTypeAnnotation.VariantLogicalTypeAnnotation) {
                    return true;
                }
            }
            current = child;
        }
        return false;
    }

    /**
     * Resolves a (possibly dotted) attribute name to its {@link Type} in {@code fullSchema}, the same way
     * {@link #buildProjectedSchema} does. Returns {@code null} when the name has no match.
     */
    @Nullable
    private static Type resolveFieldType(MessageType fullSchema, String name) {
        String[] path = ExpansionPlan.findColumn(fullSchema, name);
        return path == null ? null : fullSchema.getType(path);
    }

    private record ResolvedLeafField(Type field, DataType fileDerivedType, boolean nullable, boolean multivalued) {}

    /**
     * Resolves a dotted or top-level leaf column using {@link ExpansionPlan#findColumn} (literal-name-wins
     * precedence at every level), returning {@code null} for absent, non-leaf, too-deep, or
     * {@link DataType#UNSUPPORTED} fields.
     */
    @Nullable
    private static ResolvedLeafField resolveLeafField(MessageType fullSchema, String name) {
        String[] path = ExpansionPlan.findColumn(fullSchema, name);
        if (path == null || path.length > DatasetField.MAX_DEPTH) {
            return null;
        }
        GroupType current = fullSchema;
        boolean pathAllRequired = true;
        boolean repeated = false;
        Type field = null;
        for (String segment : path) {
            field = current.getType(segment);
            pathAllRequired = pathAllRequired && field.isRepetition(Type.Repetition.REQUIRED);
            repeated = repeated || single(field) == false;
            if (field.isPrimitive() == false) {
                current = field.asGroupType();
            }
        }
        return leafFieldFromType(field, path.length, pathAllRequired == false, repeated);
    }

    @Nullable
    private static ResolvedLeafField leafFieldFromType(Type field, int depth, boolean nullable, boolean repeated) {
        if (depth > DatasetField.MAX_DEPTH) {
            return null;
        }
        if (field.isPrimitive()) {
            DataType fileDerivedType = convertParquetTypeToEsql(field);
            if (fileDerivedType == DataType.UNSUPPORTED || fileDerivedType == DataType.NULL) {
                return null;
            }
            return new ResolvedLeafField(field, fileDerivedType, nullable, repeated);
        }
        GroupType group = field.asGroupType();
        Type element = listElement(group);
        if (element != null && element.isPrimitive()) {
            DataType fileDerivedType = convertGroupTypeToEsql(group);
            if (fileDerivedType == DataType.UNSUPPORTED || fileDerivedType == DataType.NULL) {
                return null;
            }
            return new ResolvedLeafField(field, fileDerivedType, nullable, true);
        }
        return null;
    }

    @Nullable
    private static DatasetField resolveLeafFallbackField(MessageType fullSchema, String name, @Nullable DataType preferredType) {
        ResolvedLeafField resolved = resolveLeafField(fullSchema, name);
        if (resolved == null) {
            return null;
        }
        DataType effectiveType = (preferredType != null && preferredType != DataType.NULL && preferredType != DataType.UNSUPPORTED)
            ? preferredType
            : resolved.fileDerivedType();
        return DatasetField.value(name, effectiveType, resolved.nullable());
    }

    private static Set<String> collectMultivaluedColumns(MessageType parquetSchema, List<DatasetField> schema) {
        Set<String> multivalued = new LinkedHashSet<>();
        for (DatasetField field : schema) {
            if (field.dataType() == DataType.UNSUPPORTED || field.dataType() == DataType.NULL) {
                continue;
            }
            ResolvedLeafField resolved = resolveLeafField(parquetSchema, field.name());
            if (resolved != null && resolved.multivalued()) {
                multivalued.add(field.name());
            }
        }
        return multivalued;
    }

    /**
     * The inferred projected attribute for {@code name}, resolved through {@link ExpansionPlan#findColumn} so
     * collisions like {@code "x.y"} vs {@code x -> y} use the same winning path for both binding and type.
     */
    @Nullable
    private static DatasetField resolveInferredAttribute(MessageType fullSchema, String name) {
        String[] path = ExpansionPlan.findColumn(fullSchema, name);
        if (path == null) {
            return null;
        }
        return DatasetField.value(name, convertParquetTypeToEsql(fullSchema.getType(path)), isNullablePath(fullSchema, path));
    }

    /** Nullable iff any field on {@code path} is not REQUIRED. */
    private static boolean isNullablePath(MessageType schema, String[] path) {
        GroupType current = schema;
        for (String segment : path) {
            Type child = current.getType(segment);
            if (child.isRepetition(Type.Repetition.REQUIRED) == false) {
                return true;
            }
            if (child.isPrimitive() == false) {
                current = child.asGroupType();
            }
        }
        return false;
    }

    /**
     * Builds a projected copy of {@code group} containing only the leaves reachable via {@code paths}
     * (each path is the list of segments below {@code group}). The original {@link Type.Repetition}
     * is preserved on every reconstructed group so parquet-mr doesn't complain at read time. Returns
     * {@code null} when {@code paths} is empty.
     */
    private static Type buildSubsetGroup(GroupType group, List<List<String>> paths) {
        if (paths.isEmpty()) {
            return null;
        }
        // Group paths by first segment to recurse children once per branch, preserving insertion order.
        LinkedHashMap<String, List<List<String>>> byHead = new LinkedHashMap<>();
        for (List<String> path : paths) {
            if (path.isEmpty()) {
                // A leaf request at this group: include the whole group.
                return group;
            }
            byHead.computeIfAbsent(path.get(0), k -> new ArrayList<>()).add(path.subList(1, path.size()));
        }
        Types.GroupBuilder<GroupType> builder = Types.buildGroup(group.getRepetition());
        if (group.getLogicalTypeAnnotation() != null) {
            builder = builder.as(group.getLogicalTypeAnnotation());
        }
        for (Map.Entry<String, List<List<String>>> entry : byHead.entrySet()) {
            String childName = entry.getKey();
            if (group.containsField(childName) == false) {
                continue;
            }
            Type child = group.getType(childName);
            List<List<String>> childPaths = entry.getValue();
            boolean wholeChildRequested = childPaths.stream().anyMatch(List::isEmpty);
            if (wholeChildRequested || child.isPrimitive()) {
                builder = builder.addField(child);
            } else {
                Type subset = buildSubsetGroup(child.asGroupType(), childPaths);
                if (subset != null) {
                    builder = builder.addField(subset);
                }
            }
        }
        return builder.named(group.getName());
    }

    /**
     * Recursively converts a Parquet {@link MessageType} into {@link DatasetField}s, flattening
     * nested STRUCT groups into dotted attribute names (e.g. {@code event.action}). Primitive
     * fields and {@code LIST<primitive>} groups emit at their parent's dotted path; other groups
     * (MAP, VARIANT, {@code LIST<STRUCT>}, UNION, anything not understood) surface as a single
     * {@link DataType#UNSUPPORTED} attribute at the group's dotted path. What a list or a map holds is described below
     * it; {@link #column} and {@link #describe} say what is not. Every field made counts towards the field cap.
     *
     * <p>VARIANT is deliberately not descended into. Its children are the Variant encoding's own
     * internals ({@code metadata}, {@code value}, and {@code typed_value.*} when shredded), not
     * user fields: flattening them typed the raw binary encoding as {@code keyword}, so a query
     * returned the encoding's bytes instead of the user's data. Surfacing the group as one
     * UNSUPPORTED attribute gives a clear unsupported answer instead of leaking encoding fields.
     *
     * <p>Recursion is bounded by {@link DatasetField#MAX_DEPTH}; groups deeper than the cap
     * are emitted as a single UNSUPPORTED attribute; a column past the cap also logs a DEBUG line.
     *
     * <p>Resolution rule for dotted projected names ({@link ExpansionPlan#findColumn}): at every
     * level a field named exactly the rest of the name wins over dotted-path traversal. This
     * preserves fields whose own name contains a dot — the ES|QL parser cannot distinguish
     * {@code event.action} from {@code `event.action`} so we cannot disambiguate at parse time.
     *
     * <p>Nullability follows Parquet repetition: a dotted leaf is non-nullable iff
     * every field on the path is {@link Type.Repetition#REQUIRED}. Anything else
     * ({@link Type.Repetition#OPTIONAL} or {@link Type.Repetition#REPEATED} anywhere on the path)
     * is nullable from the planner's perspective. Every field below a list or a map is nullable.
     * Defaulting everything to non-nullable would cause
     * planner rules
     * (e.g. {@code COALESCE} simplification, {@code IS NULL}/{@code IS NOT NULL} rewriting) to
     * drop legitimate null rows for {@code OPTIONAL} columns.
     */
    private List<DatasetField> convertParquetSchemaToAttributes(MessageType schema) {
        // The attributes are charged as they are built and released on return, so a declared read, which the width cap
        // does not bound, still trips the breaker part-way through a footer with millions of leaves.
        try (SchemaBuilder builder = new SchemaBuilder(blockFactory.breaker(), schemaMaxFields)) {
            for (Type field : schema.getFields()) {
                boolean required = field.isRepetition(Type.Repetition.REQUIRED);
                collectAttributes(field, field.getName(), 1, required, false, builder);
            }
            return builder.columns();
        }
    }

    /**
     * Builds a footer's schema. Every field is made here, so each counts towards the field cap and is charged to the
     * circuit breaker, in batches of {@link HeapEstimates#columnBytes} of its name; a footer with more fields than the cap
     * is refused part-way through. Closing releases everything charged. An allowance, not a measured size.
     */
    static final class SchemaBuilder implements Releasable {
        static final String LABEL = "parquet_schema_columns";
        private static final long BATCH_BYTES = 64 * 1024;

        private final CircuitBreaker breaker;
        private final int maxFields;
        private final List<DatasetField> columns = new ArrayList<>();
        private int fields;
        private long reserved;
        private long pending;

        SchemaBuilder(CircuitBreaker breaker, int maxFields) {
            this.breaker = breaker;
            this.maxFields = maxFields;
        }

        DatasetField value(String name, DataType type, boolean nullable) {
            admit(name);
            return DatasetField.value(name, type, nullable);
        }

        DatasetField struct(String name, boolean nullable, Map<String, DatasetField> fields) {
            admit(name);
            return DatasetField.struct(name, nullable, fields);
        }

        DatasetField list(String name, boolean nullable, DatasetField element) {
            admit(name);
            return DatasetField.list(name, nullable, element);
        }

        DatasetField map(String name, boolean nullable, DatasetField key, DatasetField value) {
            admit(name);
            return DatasetField.map(name, nullable, key, value);
        }

        DatasetField unsupported(String name, boolean nullable) {
            admit(name);
            return DatasetField.value(name, DataType.UNSUPPORTED, nullable);
        }

        void column(DatasetField column) {
            columns.add(column);
        }

        /** Charges the path of a top-level struct, which is flattened and so is no field. */
        void flattened(String dottedPath) {
            charge(dottedPath);
        }

        List<DatasetField> columns() {
            return columns;
        }

        private void admit(String name) {
            charge(name);
            fields++;
        }

        private void charge(String name) {
            if (fields >= maxFields) {
                throw ExternalClientException.schemaTooWide(schemaWidthMessage(maxFields));
            }
            pending += HeapEstimates.columnBytes(name.length());
            if (pending >= BATCH_BYTES) {
                long bytes = pending;
                pending = 0;
                breaker.addEstimateBytesAndMaybeBreak(bytes, LABEL);
                reserved += bytes;
            }
        }

        @Override
        public void close() {
            if (reserved > 0) {
                breaker.addWithoutBreaking(-reserved);
                reserved = 0;
            }
            pending = 0;
        }
    }

    /** Adds the columns of {@code field}: a struct's fields under dotted names, anything else as one column. */
    private void collectAttributes(
        Type field,
        String dottedPath,
        int depth,
        boolean pathAllRequired,
        boolean insideRepeated,
        SchemaBuilder schema
    ) {
        boolean repeated = insideRepeated || single(field) == false;
        if (depth <= DatasetField.MAX_DEPTH && isStruct(field)) {
            schema.flattened(dottedPath);
            for (Type child : field.asGroupType().getFields()) {
                boolean childAllRequired = pathAllRequired && child.isRepetition(Type.Repetition.REQUIRED);
                collectAttributes(child, dottedPath + "." + child.getName(), depth + 1, childAllRequired, repeated, schema);
            }
            return;
        }
        schema.column(column(field, dottedPath, depth, pathAllRequired == false, repeated, schema));
    }

    /**
     * A top-level column. A value and a list of values keep their types; anything else is described in full, unless it
     * sits below a repeated struct, whose repetition the flattened name has lost.
     */
    private static DatasetField column(Type field, String name, int depth, boolean nullable, boolean repeated, SchemaBuilder schema) {
        if (depth > DatasetField.MAX_DEPTH) {
            logger.debug(
                "Parquet field [{}] exceeds STRUCT flattening depth cap [{}]; emitting as UNSUPPORTED",
                name,
                DatasetField.MAX_DEPTH
            );
            return schema.unsupported(name, true);
        }
        if (field.isPrimitive()) {
            return schema.value(name, convertParquetTypeToEsql(field), nullable);
        }
        GroupType group = field.asGroupType();
        Type element = listElement(group);
        if (element != null && element.isPrimitive()) {
            return schema.value(name, convertGroupTypeToEsql(group), nullable);
        }
        if (repeated) {
            return schema.unsupported(name, nullable);
        }
        return describe(field, name, depth, nullable, schema);
    }

    /**
     * A Parquet field as a value, struct, list or map, with everything below it described the same way. Unsupported: a
     * variant, a malformed list, a map without exactly a key and a value, a struct with two fields of one name, and
     * anything past the depth limit.
     */
    private static DatasetField describe(Type field, String name, int depth, boolean nullable, SchemaBuilder schema) {
        if (depth > DatasetField.MAX_DEPTH) {
            return schema.unsupported(name, true);
        }
        if (field.isPrimitive()) {
            return schema.value(name, convertParquetTypeToEsql(field), nullable);
        }
        GroupType group = field.asGroupType();
        if (isVariant(group)) {
            return schema.unsupported(name, nullable);
        }
        if (isList(group)) {
            Type element = listElement(group);
            if (element == null) {
                return schema.unsupported(name, nullable);
            }
            return schema.list(name, nullable, describe(element, element.getName(), depth + 1, true, schema));
        }
        if (isMap(group)) {
            GroupType entry = mapEntry(group);
            if (entry == null) {
                return schema.unsupported(name, nullable);
            }
            DatasetField key = describe(entry.getType(0), entry.getType(0).getName(), depth + 1, true, schema);
            DatasetField value = describe(entry.getType(1), entry.getType(1).getName(), depth + 1, true, schema);
            return schema.map(name, nullable, key, value);
        }
        Map<String, DatasetField> fields = new HashMap<>();
        for (Type child : group.getFields()) {
            if (fields.put(child.getName(), structField(child, depth + 1, schema)) != null) {
                // Two fields of one name: children are held by name, so the struct cannot be described.
                return schema.unsupported(name, nullable);
            }
        }
        return schema.struct(name, nullable, fields);
    }

    /** A field of a struct; a repeated one is a list without the annotation. */
    private static DatasetField structField(Type field, int depth, SchemaBuilder schema) {
        String name = field.getName();
        if (single(field)) {
            return describe(field, name, depth, true, schema);
        }
        if (depth > DatasetField.MAX_DEPTH) {
            return schema.unsupported(name, true);
        }
        return schema.list(name, true, describe(field, name, depth + 1, true, schema));
    }

    static boolean isStruct(Type field) {
        return field.isPrimitive() == false && isListMapOrVariant(field.asGroupType()) == false;
    }

    /** The repeated group holding a map's key and value, or {@code null} when there is not exactly one of each. */
    @Nullable
    private static GroupType mapEntry(GroupType map) {
        if (map.getFieldCount() != 1) {
            return null;
        }
        Type entry = map.getType(0);
        if (entry.isPrimitive() || single(entry) || entry.asGroupType().getFieldCount() != 2) {
            return null;
        }
        GroupType keyAndValue = entry.asGroupType();
        return single(keyAndValue.getType(0)) && single(keyAndValue.getType(1)) ? keyAndValue : null;
    }

    static boolean single(Type field) {
        return field.isRepetition(Type.Repetition.REPEATED) == false;
    }

    private static boolean isList(GroupType group) {
        return group.getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.ListLogicalTypeAnnotation;
    }

    private static boolean isMap(GroupType group) {
        return group.getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.MapLogicalTypeAnnotation;
    }

    private static boolean isVariant(GroupType group) {
        return group.getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.VariantLogicalTypeAnnotation;
    }

    private static boolean isListMapOrVariant(GroupType group) {
        return isList(group) || isMap(group) || isVariant(group);
    }

    /**
     * The element of a LIST group, resolved under Parquet's backward-compatibility rules, or {@code null} when the group
     * is not a LIST with a single repeated field.
     */
    @Nullable
    static Type listElement(GroupType group) {
        if (group.getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.ListLogicalTypeAnnotation == false
            || group.getFieldCount() != 1) {
            return null;
        }
        Type repeatedType = group.getType(0);
        if (repeatedType.isRepetition(Type.Repetition.REPEATED) == false) {
            return null;
        }
        return isListElementType(repeatedType, group.getName()) ? repeatedType : repeatedType.asGroupType().getType(0);
    }

    static DataType convertParquetTypeToEsql(Type parquetType) {
        if (parquetType.isPrimitive() == false) {
            return convertGroupTypeToEsql(parquetType.asGroupType());
        }
        PrimitiveType primitive = parquetType.asPrimitiveType();
        LogicalTypeAnnotation logical = primitive.getLogicalTypeAnnotation();

        return switch (primitive.getPrimitiveTypeName()) {
            case BOOLEAN -> DataType.BOOLEAN;
            case INT32 -> {
                if (logical instanceof LogicalTypeAnnotation.IntLogicalTypeAnnotation intLogical) {
                    if (intLogical.isSigned() == false && intLogical.getBitWidth() == 32) {
                        // Widen to long
                        yield DataType.LONG;
                    }
                } else if (logical instanceof LogicalTypeAnnotation.DateLogicalTypeAnnotation) {
                    yield DataType.DATETIME;
                } else if (logical instanceof LogicalTypeAnnotation.TimeLogicalTypeAnnotation) {
                    // TIME(MILLIS) is a time of day, and the file states its unit, so it is a temporal column
                    // under the same rule as TIMESTAMP rather than a raw number: a millisecond-of-day is the
                    // epoch-millis instant on 1970-01-01, which is how both reference engines render it.
                    // isAdjustedToUTC is ignored, as it is for TIMESTAMP.
                    yield DataType.DATETIME;
                } else if (logical instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation) {
                    yield DataType.DOUBLE;
                }
                yield DataType.INTEGER;
            }
            case INT64 -> {
                if (logical instanceof LogicalTypeAnnotation.IntLogicalTypeAnnotation intLogical) {
                    if (intLogical.isSigned() == false && intLogical.getBitWidth() == 64) {
                        yield DataType.UNSIGNED_LONG;
                    }
                } else if (logical instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation ts) {
                    // Map by unit so sub-millisecond precision is preserved: MILLIS fits DATETIME (epoch-millis),
                    // while MICROS/NANOS require DATE_NANOS (epoch-nanos). See ParquetColumnDecoding#convertTemporalToNanos.
                    yield switch (ts.getUnit()) {
                        case MILLIS -> DataType.DATETIME;
                        case MICROS, NANOS -> DataType.DATE_NANOS;
                    };
                } else if (logical instanceof LogicalTypeAnnotation.TimeLogicalTypeAnnotation) {
                    // TIME(MICROS|NANOS), the INT64 units, for the same reason as TIME(MILLIS) above: a
                    // nanosecond-of-day on 1970-01-01. DATE_NANOS keeps the sub-millisecond precision the
                    // annotation states, exactly as TIMESTAMP(MICROS|NANOS) does.
                    yield DataType.DATE_NANOS;
                } else if (logical instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation) {
                    yield DataType.DOUBLE;
                }
                yield DataType.LONG;
            }
            case INT96 -> DataType.DATETIME;
            case FLOAT, DOUBLE -> DataType.DOUBLE;
            case BINARY, FIXED_LEN_BYTE_ARRAY -> {
                if (logical instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation) {
                    yield DataType.DOUBLE;
                }
                if (logical instanceof LogicalTypeAnnotation.Float16LogicalTypeAnnotation) {
                    yield DataType.DOUBLE;
                }
                if (logical instanceof LogicalTypeAnnotation.BsonLogicalTypeAnnotation) {
                    // BSON is a binary document container, not UTF-8 text, so it is not KEYWORD-safe.
                    yield DataType.UNSUPPORTED;
                }
                if (logical instanceof LogicalTypeAnnotation.IntervalLogicalTypeAnnotation) {
                    // INTERVAL is 12 bytes representing months+days+ms layout and had no single ESQL equivalent:
                    // DATE_PERIOD is year/quarter/months/week/days, and TIME_DURATION is hours/minutes/secs/millis.
                    yield DataType.UNSUPPORTED;
                }
                // Everything else maps to KEYWORD: string/enum/json annotations, UUID (rendered as a hex
                // string), and un-annotated BINARY/FIXED_LEN_BYTE_ARRAY. Legacy writers (Impala, older Spark)
                // and much real-world data store strings as un-annotated BINARY, so mapping those to
                // UNSUPPORTED would silently drop legitimate string columns. ES|QL requires KEYWORD bytes to
                // be valid UTF-8 (the TopN Utf8 encoders index a table by the raw lead byte), so the reader
                // sanitizes malformed bytes to U+FFFD on read, keeping KEYWORD operations total even when a
                // column genuinely holds arbitrary bytes.
                yield DataType.KEYWORD;
            }
            default -> DataType.UNSUPPORTED;
        };
    }

    /**
     * Handles Parquet group types. Supports LIST of primitives by extracting the element type;
     * everything else (MAP, VARIANT, LIST&lt;STRUCT&gt;, UNION) is UNSUPPORTED.
     */
    private static DataType convertGroupTypeToEsql(GroupType groupType) {
        Type element = listElement(groupType);
        return element != null && element.isPrimitive() ? convertParquetTypeToEsql(element) : DataType.UNSUPPORTED;
    }

    /**
     * Applies Parquet's backward-compatibility rules for deciding whether the repeated type in a LIST
     * is itself the element or is the standard three-level wrapper around the element.
     */
    private static boolean isListElementType(Type repeatedType, String parentName) {
        if (repeatedType.isPrimitive()) {
            return true;
        }
        GroupType repeatedGroup = repeatedType.asGroupType();
        return repeatedGroup.getFieldCount() != 1
            || repeatedGroup.getType(0).isRepetition(Type.Repetition.REPEATED)
            || repeatedType.getName().equals("array")
            || repeatedType.getName().equals(parentName + "_tuple");
    }

    /**
     * When the query plan type cannot be satisfied from this file's Parquet-derived ESQL type — neither by the same
     * widening rules as {@link EsqlDataTypeConverter#commonType} (plus KEYWORD/TEXT interchangeability) nor by a
     * declared-type coercion the decode paths implement ({@link DeclaredTypeCoercions#supports}) — emit a response
     * Warning header (and log a warning) and read the column as null instead of failing at decode time. The warning
     * header lets clients see — alongside other recoverable ES|QL warnings — exactly which columns were silently
     * null-replaced. This is the per-file manifestation of the castability check the resolver already ran against the
     * anchor footer: a multi-file glob can drift from the anchor, and a drifted file that is neither compatible nor
     * coercible must not decode garbage.
     * <p>
     * The {@code DeclaredTypeCoercions#supports} escape — which admits lossy narrowing (e.g. {@code int64}&rarr;
     * {@code integer}) — is honored only for a column in {@code declaredTypeColumns}, i.e. one whose target type came
     * from an explicit declaration and therefore licenses a per-value coerce (null on overflow). For an INFERRED target
     * the escape does not apply: a cross-file clash (e.g. {@code first_file_wins} froze the column to a narrower type
     * from the anchor file) must widen-or-null, never downcast — so an inferred column null-fills whenever it is not
     * widening-compatible.
     * <p>
     * A declared column that is neither is a read failure of that column in this file, so the read's
     * {@code errorPolicy} decides it ({@link DeclaredTypeCoercions#onUncoercibleColumn}): {@code fail_fast} fails the
     * read, {@code null_field} nulls the column as above, and {@code skip_row} drops every row of the file, which the
     * caller does when this returns non-{@code null}.
     *
     * @param otherNullDetails why other columns read null, reported together with the columns found here
     * @return under {@code skip_row}, why every row of the file must be dropped; otherwise {@code null}
     */
    @Nullable
    private static String validatePlannerTypesAgainstFile(
        Logger logger,
        String fileLocation,
        ParquetFileReader reader,
        List<DatasetField> attributes,
        ColumnInfo[] columnInfos,
        Set<String> declaredTypeColumns,
        ErrorPolicy errorPolicy,
        List<String> otherNullDetails,
        List<ExpansionPlan.Unconvertible> unconvertibleChildren,
        @Nullable Consumer<String> warningSink
    ) {
        MessageType fullSchema = reader.getFileMetaData().getSchema();
        List<String> nullDetails = new ArrayList<>(otherNullDetails);
        List<ExpansionPlan.Unconvertible> unconvertible = new ArrayList<>();
        for (int i = 0; i < attributes.size(); i++) {
            if (columnInfos[i] == null) {
                continue;
            }
            DatasetField attr = attributes.get(i);
            if (attr.dataType() == DataType.NULL || attr.dataType() == DataType.UNSUPPORTED) {
                continue;
            }
            Type resolved = resolveFieldType(fullSchema, attr.name());
            if (resolved == null) {
                continue;
            }
            DataType actualInFile = convertParquetTypeToEsql(resolved);
            // The lossy-narrowing coercion escape is reserved for DECLARED columns; an inferred target may only widen.
            boolean declared = declaredTypeColumns.contains(attr.name());
            if (readableAs(attr.dataType(), actualInFile, declared) == false) {
                unconvertible.add(new ExpansionPlan.Unconvertible(attr.name(), actualInFile, attr.dataType(), declared));
                columnInfos[i] = null;
            }
        }
        // A child of an expanded list with a declared type follows the same rule as a column outside the list.
        unconvertible.addAll(unconvertibleChildren);
        SkipWarnings dropWarnings = null;
        String dropReason = null;
        for (ExpansionPlan.Unconvertible column : unconvertible) {
            String outcome = "returning null";
            if (column.declared() && errorPolicy.isStrict()) {
                DeclaredTypeCoercions.onUncoercibleColumn(column.name(), fileLocation, column.inFile(), column.wanted(), null);
            } else if (column.declared() && errorPolicy.mode() == ErrorPolicy.Mode.SKIP_ROW) {
                if (dropWarnings == null) {
                    dropWarnings = new SkipWarnings(DeclaredTypeCoercions.uncoercibleColumnsDropSummary(fileLocation), warningSink);
                }
                DeclaredTypeCoercions.onUncoercibleColumn(column.name(), fileLocation, column.inFile(), column.wanted(), dropWarnings);
                if (dropReason == null) {
                    dropReason = DeclaredTypeCoercions.uncoercibleColumnDetail(column.name(), column.inFile(), column.wanted());
                }
                outcome = "skipping the file's rows";
            } else {
                nullDetails.add(DeclaredTypeCoercions.uncoercibleColumnDetail(column.name(), column.inFile(), column.wanted()));
            }
            logger.warn(
                "Column [{}] in [{}] is [{}] in the file, [{}] in the query; {}",
                column.name(),
                fileLocation,
                column.inFile().typeName(),
                column.wanted().typeName(),
                outcome
            );
        }
        // Only if no declared column drops the file's rows: a column of rows that never reach the page does not read null.
        if (dropReason == null) {
            warnReadsNull(fileLocation, nullDetails, warningSink);
        }
        return dropReason;
    }

    /** Why the list or a child reads null, for a file that gives rows; a file that gives none has no row to warn of. */
    private static List<String> nullReasonsWithRows(
        ExpansionPlan.Resolved expansion,
        List<BlockMetaData> blocks,
        @Nullable boolean[] pruningSurvivors
    ) {
        return expansion.nullReasons().isEmpty() || rowCount(blocks, pruningSurvivors) == 0 ? List.of() : expansion.nullReasons();
    }

    private static void warnReadsNull(String fileLocation, List<String> details, @Nullable Consumer<String> warningSink) {
        if (details.isEmpty()) {
            return;
        }
        SkipWarnings warnings = new SkipWarnings(DeclaredTypeCoercions.uncoercibleColumnsNullSummary(fileLocation), warningSink);
        details.forEach(warnings::add);
    }

    /** The rows of every row group this reader covers: the whole file, or the row groups of its range. */
    private static long rowCount(ParquetFileReader reader) {
        return rowCount(reader.getRowGroups(), null);
    }

    private static long rowCount(List<BlockMetaData> rowGroups, @Nullable boolean[] rowGroupMask) {
        long rows = 0;
        for (int i = 0; i < rowGroups.size(); i++) {
            if (rowGroupMask != null && rowGroupMask[i] == false) {
                continue;
            }
            rows += rowGroups.get(i).getRowCount();
        }
        return rows;
    }

    /**
     * Whether values from a column whose Parquet schema maps to {@code fileDerived} can be read using
     * the planner's {@code planner} type (same widening notion as globbed external sources). Package-private so the
     * deferred-extraction path ({@link ParquetColumnExtractor#coercionAdmissible}) makes the identical widening
     * decision as the eager gate — the two must agree or a column reads differently depending on whether extraction
     * was deferred.
     */
    static boolean plannerTypeCompatibleWithFileDerivedType(DataType planner, DataType fileDerived) {
        DataType unified = EsqlDataTypeConverter.commonType(planner, fileDerived);
        return unified != null && unified.equals(planner);
    }

    /**
     * Whether a column that the file has as {@code inFile} can be read as {@code wanted}: by widening, or, when the dataset
     * declares the column's type, by any conversion a declared type allows. One rule for a column and for a child of an
     * expanded list.
     */
    static boolean readableAs(DataType wanted, DataType inFile, boolean declared) {
        return plannerTypeCompatibleWithFileDerivedType(wanted, inFile) || (declared && supportsParquetDeclaredCoercion(inFile, wanted));
    }

    /**
     * Column-at-a-time Parquet iterator. Flat columns (maxRepLevel == 0) are decoded via
     * {@link PageColumnReader} which bulk-decodes definition levels and values directly from
     * page bytes, bypassing parquet-mr's row-at-a-time {@link ColumnReader}. List columns
     * (maxRepLevel > 0) continue using {@link ColumnReadStoreImpl} and {@link ColumnReader}
     * since they require stateful multi-value handling via repetition levels.
     */
    private static class ParquetColumnIterator implements CloseableIterator<Page> {
        private final ParquetFileReader reader;
        private final MessageType projectedSchema;
        private final List<DatasetField> attributes;
        private final int batchSize;
        private final BlockFactory blockFactory;
        private final String createdBy;
        private final String fileLocation;
        private final boolean hasRecordFilter;
        @Nullable
        private final ParquetReaderCounters counters;
        private int rowBudget;

        /** Per-column metadata; null for attributes not present in the file. */
        private final ColumnInfo[] columnInfos;
        private final boolean hasListColumns;
        /**
         * File-global first-row offsets per row group; mirrors the field of the same name on
         * {@link OptimizedParquetColumnIterator}. {@code null} when the projection has no
         * {@code _rowPosition} column.
         */
        private final long[] rowGroupFirstRowGlobal;
        /** Index of the {@code _rowPosition} slot in {@link #columnInfos}, or {@code -1}. */
        private final int rowPositionColumnIndex;

        private PageReadStore rowGroup;
        private PageColumnReader[] pageColumnReaders;
        private ColumnReader[] columnReaders;
        private ParquetColumnDecoding.ListColumnReader[] listColumnReaders;
        /** Per-column uncompressed byte size for the current row group (0 if unknown). */
        private long[] columnUncompressedBytes;
        private long rowsRemainingInGroup;
        private long rowsBeforeCurrentGroup;
        private boolean validateListExhaustion;
        private boolean exhausted = false;
        private int rowGroupOrdinal = -1;
        private int pageBatchIndexInRowGroup = 0;
        /**
         * Lazily-created sink for per-value declared-coercion failures (capped response Warning
         * headers + nulled cells); shared by every column and row group of this iterator so the
         * cap is per read, not per column chunk.
         */
        private SkipWarnings coercionWarnings;
        private final ParquetColumnDecoding.ListCorruptionHandler listCorruptionHandler;
        /** See {@link #nullListElementWarnings()}. */
        private SkipWarnings nullListElementWarnings;
        /** The read's error policy; strict ({@code fail_fast}) makes {@link #coercionWarnings()} return {@code null}. */
        private final ErrorPolicy errorPolicy;
        /**
         * Per-batch row-drop accumulator for {@code skip_row} mode; {@code null} for other modes.
         * Initialized once in the constructor; {@link ColumnarRowDropHelper#beginBatch} is called
         * before each decoded batch in {@link #next()}.
         */
        @Nullable
        private final ColumnarRowDropHelper rowDropHelper;
        /**
         * Relay for this read's informational warnings, or {@code null} to fall back to emitting directly via
         * {@code HeaderWarning}. Under the async source this iterator runs on a background reader thread, so a
         * non-null sink (the source buffer relay) is required for the warnings to reach the response; see
         * {@link #coercionWarnings()}.
         */
        @Nullable
        private final Consumer<String> warningSink;
        /** Deferred absent-column warnings emitted on the first batch (null when already emitted or nothing to warn). */
        @Nullable
        private String[] pendingAbsentWarnings;
        /** Sink for deferred absent-column warnings; nulled after first emission. */
        @Nullable
        private Consumer<String> pendingAbsentWarnSink;

        /**
         * The coercion-failure sink for this read, or {@code null} under {@code fail_fast} — the
         * strict contract of {@link DeclaredTypeCoercions#castBlock} and
         * {@link DeclaredTypeCoercions#onCoercionFailure}, where a {@code null} sink means the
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

        /**
         * The sink for the notice that a LIST column returned fewer values than the file holds, because its lists
         * carry null elements an ES|QL multivalue cannot represent. Lazily created and shared by every column and
         * row group of this iterator, so {@link SkipWarnings#addOnce} deduplicates one column's notice across every
         * batch of the read.
         * <p>
         * Deliberately NOT policy-gated like {@link #coercionWarnings()}: that gate is correct there because
         * coercion warn+null only <em>happens</em> under a lenient policy, whereas this drop is forced by the Block
         * representation and therefore happens under every {@code error_mode} — including the default
         * {@code fail_fast}. A notice that appeared only under a lenient policy would leave the default
         * configuration silent, which is the bug. It follows that {@code fail_fast} warns here rather than failing:
         * the loss is a representation limit, not malformed input, so failing would make every null-bearing LIST
         * column unreadable by default.
         */
        private SkipWarnings nullListElementWarnings() {
            if (nullListElementWarnings == null) {
                nullListElementWarnings = new SkipWarnings(ParquetColumnDecoding.NULL_LIST_ELEMENTS_SUMMARY, warningSink);
            }
            return nullListElementWarnings;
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

        ParquetColumnIterator(
            ParquetFileReader reader,
            MessageType projectedSchema,
            List<DatasetField> attributes,
            int batchSize,
            BlockFactory blockFactory,
            int rowLimit,
            String createdBy,
            String fileLocation,
            boolean hasRecordFilter,
            long[] rowGroupFirstRowGlobalOverride,
            @Nullable ParquetReaderCounters counters,
            Map<String, String> declaredDateFormats,
            Set<String> declaredTypeColumns,
            ErrorPolicy errorPolicy,
            @Nullable Consumer<String> warningSink,
            @Nullable SharedErrorBudget sharedErrorBudget
        ) {
            this.errorPolicy = errorPolicy;
            this.warningSink = warningSink;
            this.listCorruptionHandler = new ParquetColumnDecoding.ListCorruptionHandler(
                errorPolicy,
                fileLocation,
                warningSink,
                false,
                sharedErrorBudget
            );
            this.rowDropHelper = sharedErrorBudget != null
                ? ColumnarRowDropHelper.forSharedBudget(sharedErrorBudget)
                : ColumnarRowDropHelper.forPolicy(errorPolicy, fileLocation);
            this.reader = reader;
            this.projectedSchema = projectedSchema;
            this.attributes = attributes;
            this.batchSize = batchSize;
            this.blockFactory = blockFactory;
            this.rowBudget = rowLimit;
            this.createdBy = createdBy != null ? createdBy : "";
            this.fileLocation = fileLocation;
            this.hasRecordFilter = hasRecordFilter;
            this.counters = counters;

            reader.setRequestedSchema(projectedSchema);

            this.columnInfos = buildColumnInfos(projectedSchema, attributes, declaredDateFormats);
            String[] absentWarnings = buildAbsentColumnWarnings(attributes, this.columnInfos, Set.of());
            if (absentWarnings.length > 0 && warningSink != null) {
                this.pendingAbsentWarnings = absentWarnings;
                this.pendingAbsentWarnSink = warningSink;
            }
            boolean foundListCol = false;
            int rowPosIdx = -1;
            for (int i = 0; i < columnInfos.length; i++) {
                if (columnInfos[i] != null) {
                    if (columnInfos[i].isRowPosition()) {
                        rowPosIdx = i;
                    } else if (columnInfos[i].maxRepLevel() > 0) {
                        foundListCol = true;
                    }
                }
            }
            this.hasListColumns = foundListCol;
            this.rowPositionColumnIndex = rowPosIdx;
            // The baseline iterator uses parquet-mr's readNextFilteredRowGroup, which does
            // stats-based row-group skipping when a record filter is set. Skipped row groups
            // would break our rowGroupOrdinal++ tracking and yield wrong file-global ids.
            // Production deferred extraction always goes through OptimizedParquetColumnIterator,
            // which drives row-group iteration itself; this guard keeps the baseline path honest
            // for tests and explicitly-forced fallbacks.
            if (rowPosIdx >= 0 && hasRecordFilter) {
                throw new IllegalStateException(
                    "Parquet baseline iterator cannot emit ["
                        + ColumnExtractor.ROW_POSITION_COLUMN
                        + "] when a record filter is active; route this read through the optimized iterator"
                );
            }
            // For full-file reads the prefix sum can be derived from the reader's blocks. For
            // range-restricted reads the caller passes the file-global offsets so the emitted
            // identities match the full-file address space the extractor uses.
            if (rowPosIdx >= 0) {
                if (rowGroupFirstRowGlobalOverride != null) {
                    this.rowGroupFirstRowGlobal = rowGroupFirstRowGlobalOverride;
                } else {
                    List<BlockMetaData> blocks = reader.getRowGroups();
                    long[] offsets = new long[blocks.size() + 1];
                    long sum = 0L;
                    for (int i = 0; i < blocks.size(); i++) {
                        offsets[i] = sum;
                        sum += blocks.get(i).getRowCount();
                    }
                    offsets[blocks.size()] = sum;
                    this.rowGroupFirstRowGlobal = offsets;
                }
            } else {
                this.rowGroupFirstRowGlobal = null;
            }
            String dropReason = validatePlannerTypesAgainstFile(
                logger,
                fileLocation,
                reader,
                attributes,
                columnInfos,
                declaredTypeColumns,
                errorPolicy,
                List.of(),
                List.of(),
                warningSink
            );
            if (dropReason != null) {
                // Charged once, here, so no row group of this file is decoded only to be dropped.
                ColumnarRowDropHelper.dropWholeRead(sharedErrorBudget, errorPolicy, fileLocation, rowCount(reader), dropReason);
                exhausted = true;
            }
        }

        @Override
        public boolean hasNext() {
            if (exhausted) {
                return false;
            }
            if (rowBudget != FormatReader.NO_LIMIT && rowBudget <= 0) {
                exhausted = true;
                return false;
            }
            if (rowsRemainingInGroup > 0) {
                return true;
            }
            try {
                return advanceRowGroup();
            } catch (IOException e) {
                throw ParquetReadFailures.wrap(
                    e,
                    "Failed to read Parquet row group [" + (rowGroupOrdinal + 1) + "] in file [" + fileLocation + "]"
                );
            }
        }

        private void closePageColumnReaders() {
            if (pageColumnReaders != null) {
                PageColumnReader[] readers = pageColumnReaders;
                pageColumnReaders = null;
                Releasables.close(readers);
            }
        }

        private boolean advanceRowGroup() throws IOException {
            closePageColumnReaders();
            if (rowGroup != null) {
                rowsBeforeCurrentGroup += rowGroup.getRowCount();
                rowGroup.close();
                rowGroup = null;
            }
            rowGroup = reader.readNextFilteredRowGroup();
            if (rowGroup == null) {
                exhausted = true;
                return false;
            }
            validateListExhaustion = rowGroup.getRowIndexes().isEmpty();
            rowGroupOrdinal++;
            pageBatchIndexInRowGroup = 0;
            rowsRemainingInGroup = rowGroup.getRowCount();

            if (hasRecordFilter == false) {
                RowRanges allRows = RowRanges.all(rowsRemainingInGroup);
                pageColumnReaders = new PageColumnReader[columnInfos.length];
                for (int i = 0; i < columnInfos.length; i++) {
                    ColumnInfo ci = columnInfos[i];
                    if (ci != null && ci.isRowPosition() == false && ci.maxRepLevel() == 0) {
                        PageReader pageReader = rowGroup.getPageReader(ci.descriptor());
                        pageColumnReaders[i] = new PageColumnReader(
                            pageReader,
                            ci.descriptor(),
                            ci,
                            allRows,
                            coercionWarnings(),
                            warningSink
                        );
                    }
                }
                if (rowDropHelper != null) {
                    var sink = (IntConsumer) rowDropHelper::markFailed;
                    for (PageColumnReader r : pageColumnReaders) {
                        if (r != null) r.setFailedPositionSink(sink);
                    }
                }
            } else {
                pageColumnReaders = null;
            }

            if (hasRecordFilter || hasListColumns) {
                ColumnReadStoreImpl store = new ColumnReadStoreImpl(
                    rowGroup,
                    new ParquetColumnDecoding.NoOpGroupConverter(projectedSchema),
                    projectedSchema,
                    createdBy
                );
                columnReaders = new ColumnReader[columnInfos.length];
                listColumnReaders = new ParquetColumnDecoding.ListColumnReader[columnInfos.length];
                columnUncompressedBytes = new long[columnInfos.length];

                // Best-effort: rowGroupOrdinal may not match the physical block index when
                // readNextFilteredRowGroup() skips entire row groups. A wrong hint only affects
                // pre-sizing (falls back to grow-on-demand), not correctness.
                List<BlockMetaData> rowGroups = reader.getRowGroups();
                Map<String, Long> chunkSizes = Map.of();
                if (rowGroupOrdinal >= 0 && rowGroupOrdinal < rowGroups.size()) {
                    BlockMetaData block = rowGroups.get(rowGroupOrdinal);
                    chunkSizes = new HashMap<>();
                    for (ColumnChunkMetaData chunk : block.getColumns()) {
                        chunkSizes.put(chunk.getPath().toDotString(), chunk.getTotalUncompressedSize());
                    }
                }

                for (int i = 0; i < columnInfos.length; i++) {
                    if (columnInfos[i] != null && columnInfos[i].isRowPosition() == false) {
                        boolean needColumnReader = hasRecordFilter
                            ? (pageColumnReaders == null || pageColumnReaders[i] == null)
                            : columnInfos[i].maxRepLevel() > 0;
                        if (needColumnReader) {
                            columnReaders[i] = store.getColumnReader(columnInfos[i].descriptor());
                            if (columnInfos[i].maxRepLevel() > 0) {
                                listColumnReaders[i] = ParquetColumnDecoding.ListColumnReader.bind(
                                    columnReaders[i],
                                    columnInfos[i],
                                    listCorruptionHandler,
                                    attributes.get(i).name(),
                                    fileLocation,
                                    rowGroupOrdinal,
                                    rowsBeforeCurrentGroup
                                );
                            }
                            String colPath = String.join(".", columnInfos[i].descriptor().getPath());
                            Long size = chunkSizes.get(colPath);
                            columnUncompressedBytes[i] = size != null ? size : 0L;
                        }
                    }
                }
            } else {
                columnReaders = null;
                listColumnReaders = null;
                columnUncompressedBytes = null;
            }
            if (rowsRemainingInGroup == 0 && validateListExhaustion) {
                validateListColumnsExhausted();
            }
            return rowsRemainingInGroup > 0;
        }

        @Override
        public Page next() {
            if (hasNext() == false) {
                throw new NoSuchElementException();
            }
            // Cap input to remaining rowBudget on the baseline path so rows past LIMIT are neither
            // decoded nor charged to skip_row error budgets (dropped rows only shrink output).
            int effectiveBatch = rowBudget != FormatReader.NO_LIMIT ? Math.min(batchSize, rowBudget) : batchSize;
            int rowsToRead = (int) Math.min(effectiveBatch, rowsRemainingInGroup);
            // Pre-decrement snapshot of the in-block index of this batch's first row. Used to
            // synthesise the {@code _rowPosition} block when present in the projection. The
            // baseline path requires hasRecordFilter==false (enforced in the constructor), so
            // rowGroupOrdinal is always the physical block index here.
            int firstRowOfBatchInRG = (int) (rowGroup.getRowCount() - rowsRemainingInGroup);

            if (rowDropHelper != null) {
                rowDropHelper.beginBatch(rowsToRead);
            }
            IntConsumer failedSink = rowDropHelper != null ? rowDropHelper::markFailed : null;

            Block[] blocks = new Block[attributes.size()];
            int producedRows = rowsToRead;
            try {
                for (int col = 0; col < columnInfos.length; col++) {
                    ColumnInfo info = columnInfos[col];
                    if (info == null) {
                        blocks[col] = blockFactory.newConstantNullBlock(rowsToRead);
                    } else if (info.isRowPosition()) {
                        long base = rowGroupFirstRowGlobal[rowGroupOrdinal] + firstRowOfBatchInRG;
                        long[] values = new long[rowsToRead];
                        for (int i = 0; i < rowsToRead; i++) {
                            values[i] = base + i;
                        }
                        blocks[col] = blockFactory.newLongArrayVector(values, rowsToRead).asBlock();
                    } else {
                        try {
                            if (pageColumnReaders != null && pageColumnReaders[col] != null) {
                                // sink was already set on the reader via setFailedPositionSink
                                blocks[col] = pageColumnReaders[col].readBatch(rowsToRead, blockFactory);
                            } else {
                                blocks[col] = readColumnBlock(
                                    columnReaders[col],
                                    listColumnReaders != null ? listColumnReaders[col] : null,
                                    info,
                                    rowsToRead,
                                    col,
                                    failedSink
                                );
                            }
                        } catch (CircuitBreakingException e) {
                            throw e;
                        } catch (Exception e) {
                            DatasetField attr = attributes.get(col);
                            throw ParquetReadFailures.wrap(
                                e,
                                "Failed to read Parquet column ["
                                    + attr.name()
                                    + "] (type "
                                    + attr.dataType()
                                    + ") at row group ["
                                    + (rowGroupOrdinal + 1)
                                    + "] page batch ["
                                    + pageBatchIndexInRowGroup
                                    + "] in file ["
                                    + fileLocation
                                    + "]"
                            );
                        }
                    }
                }
                if (rowDropHelper != null && rowDropHelper.hasFailures()) {
                    blocks = rowDropHelper.filterBlocks(blocks, blockFactory);
                    producedRows = rowsToRead - rowDropHelper.failedCount();
                }
            } catch (CircuitBreakingException e) {
                ParquetReadFailures.closePreservingCause(e, blocks);
                throw e;
            } catch (Exception e) {
                ParquetReadFailures.closePreservingCause(e, blocks);
                throw ParquetReadFailures.wrap(
                    e,
                    "Failed to create Page batch at row group ["
                        + (rowGroupOrdinal + 1)
                        + "] page batch ["
                        + pageBatchIndexInRowGroup
                        + "] in file ["
                        + fileLocation
                        + "]"
                );
            }

            // Keep budget accounting outside the wrapping try: a budget failure is a client-data
            // ParsingException (HTTP 400), not a Parquet read failure. LIST recoveries and row
            // drops share this one counter for the iterator.
            int droppedRows = rowDropHelper != null ? rowDropHelper.failedCount() : 0;
            try {
                listCorruptionHandler.completeBatch(rowsToRead, droppedRows);
            } catch (RuntimeException e) {
                ParquetReadFailures.closePreservingCause(e, blocks);
                throw e;
            }

            pageBatchIndexInRowGroup++;
            rowsRemainingInGroup -= rowsToRead;
            if (rowsRemainingInGroup == 0 && validateListExhaustion) {
                try {
                    validateListColumnsExhausted();
                } catch (RuntimeException e) {
                    ParquetReadFailures.closePreservingCause(e, blocks);
                    throw e;
                }
            }
            Page page = new Page(blocks);
            if (rowBudget != FormatReader.NO_LIMIT) {
                assert producedRows <= rowBudget : "baseline input cap must bound producedRows by rowBudget";
                rowBudget -= producedRows;
            }
            if (counters != null) {
                counters.addRowsEmitted(producedRows);
            }
            // Emit only after the page is fully built: if any column read above threw, we
            // should not warn about absent columns — no data was produced for this batch.
            emitAbsentColumnWarningsOnce();
            return page;
        }

        private void validateListColumnsExhausted() {
            if (listColumnReaders == null) {
                return;
            }
            for (ParquetColumnDecoding.ListColumnReader listReader : listColumnReaders) {
                if (listReader != null) {
                    listReader.validateExhausted();
                }
            }
        }

        private Block readColumnBlock(
            ColumnReader cr,
            @Nullable ParquetColumnDecoding.ListColumnReader listReader,
            ColumnInfo info,
            int rowsToRead,
            int colIndex,
            @Nullable IntConsumer failedPositionSink
        ) {
            // Declared-type coercion beyond the fused pairs: decode the column at the file's own
            // type with the arms below, then coerce the block to the declared type. Per-value
            // failures follow the read's error policy: the default nulls the cell + emits a
            // response Warning, fail_fast fails the read (null sink from coercionWarnings()).
            DataType declared = info.esqlType();
            DataType fileType = info.fileEsqlType();
            if (ParquetColumnDecoding.needsBlockCast(fileType, declared, info.dateFormatter() != null)) {
                Block physical = readColumnBlock(cr, listReader, info.fileTyped(), rowsToRead, colIndex, null);
                try {
                    return DeclaredTypeCoercions.castBlock(
                        physical,
                        fileType,
                        declared,
                        info.dateFormatter(),
                        blockFactory,
                        attributes.get(colIndex).name(),
                        coercionWarnings(),
                        failedPositionSink
                    );
                } finally {
                    physical.close();
                }
            }
            if (info.maxRepLevel() > 0) {
                return ParquetColumnDecoding.readListColumn(
                    listReader,
                    info,
                    rowsToRead,
                    blockFactory,
                    attributes.get(colIndex).name(),
                    coercionWarnings(),
                    failedPositionSink,
                    warningSink,
                    nullListElementWarnings()
                );
            }
            // WARNING: the dispatching logic below is duplicated in PageColumnReader#readBatch
            // KEEP IN SYNC!
            return switch (info.esqlType()) {
                case BOOLEAN -> readBooleanColumn(cr, info.maxDefLevel(), rowsToRead);
                case INTEGER -> readIntColumn(cr, info.maxDefLevel(), rowsToRead);
                case LONG, UNSIGNED_LONG -> {
                    if (info.parquetType() == PrimitiveType.PrimitiveTypeName.INT32) {
                        // Only an INT annotation declaring itself unsigned widens unsigned; a bare INT32 and any
                        // other annotation sign-extend. Asking the shared predicate rather than casting also keeps
                        // an INT64 that renders LONG under some other annotation from reaching a cast that throws.
                        yield readInt32WidenedToLongColumn(
                            cr,
                            info.maxDefLevel(),
                            rowsToRead,
                            ParquetColumnDecoding.isUnsignedInt32(info.logicalType()) == false
                        );
                    }
                    // A 64-bit unsigned column maps to UNSIGNED_LONG, which ESQL stores sign-flip-encoded
                    // (value ^ 2^63) so signed-long ordering matches unsigned ordering. The output edge always
                    // decodes UNSIGNED_LONG blocks, so the read path must emit the encoded form here.
                    yield readLongColumn(cr, info.maxDefLevel(), rowsToRead, info.esqlType() == DataType.UNSIGNED_LONG);
                }
                case DOUBLE -> readDoubleColumn(cr, info, rowsToRead);
                case KEYWORD, TEXT, IP -> {
                    long totalRows = rowGroup.getRowCount();
                    long scaledHint = info.esqlType() == DataType.IP
                        ? (long) rowsToRead * InetAddressPoint.BYTES
                        : (totalRows > 0 ? (columnUncompressedBytes[colIndex] * rowsToRead) / totalRows : 0L);
                    yield readBytesRefColumn(cr, info, rowsToRead, scaledHint);
                }
                case DATETIME -> readDatetimeColumn(cr, info, rowsToRead, attributes.get(colIndex).name(), failedPositionSink);
                case DATE_NANOS -> readDateNanosColumn(cr, info, rowsToRead);
                default -> {
                    ParquetColumnDecoding.skipValues(cr, rowsToRead);
                    yield blockFactory.newConstantNullBlock(rowsToRead);
                }
            };
        }

        private Block readBooleanColumn(ColumnReader cr, int maxDef, int rows) {
            boolean[] values = ValueArrays.booleans(rows, maxDef > 0);
            BitSet isNull = maxDef > 0 ? new BitSet(rows) : null;
            boolean noNulls = true;
            for (int i = 0; i < rows; i++) {
                if (maxDef > 0 && cr.getCurrentDefinitionLevel() < maxDef) {
                    isNull.set(i);
                    noNulls = false;
                } else {
                    values[i] = cr.getBoolean();
                }
                cr.consume();
            }
            if (noNulls) {
                return blockFactory.newBooleanArrayVector(values, rows).asBlock();
            }
            return blockFactory.newBooleanArrayBlock(values, rows, null, isNull, Block.MvOrdering.UNORDERED);
        }

        private Block readIntColumn(ColumnReader cr, int maxDef, int rows) {
            int[] values = ValueArrays.ints(rows, maxDef > 0);
            BitSet isNull = maxDef > 0 ? new BitSet(rows) : null;
            boolean noNulls = true;
            for (int i = 0; i < rows; i++) {
                if (maxDef > 0 && cr.getCurrentDefinitionLevel() < maxDef) {
                    isNull.set(i);
                    noNulls = false;
                } else {
                    values[i] = cr.getInteger();
                }
                cr.consume();
            }
            if (noNulls) {
                return blockFactory.newIntArrayVector(values, rows).asBlock();
            }
            return blockFactory.newIntArrayBlock(values, rows, null, isNull, Block.MvOrdering.UNORDERED);
        }

        /**
         * Parquet INT32 columns do not support {@link ColumnReader#getLong()}; widen safely to long for planner LONG.
         */
        private Block readInt32WidenedToLongColumn(ColumnReader cr, int maxDef, int rows, boolean signed) {
            long[] values = ValueArrays.longs(rows, maxDef > 0);
            BitSet isNull = maxDef > 0 ? new BitSet(rows) : null;
            boolean noNulls = true;
            for (int i = 0; i < rows; i++) {
                if (maxDef > 0 && cr.getCurrentDefinitionLevel() < maxDef) {
                    isNull.set(i);
                    noNulls = false;
                } else {
                    values[i] = signed ? cr.getInteger() : Integer.toUnsignedLong(cr.getInteger());
                }
                cr.consume();
            }
            return ColumnBlockConversions.longColumn(blockFactory, values, rows, noNulls, false, isNull, false);
        }

        /**
         * Reads a Parquet INT64 column into a {@code LONG}/{@code UNSIGNED_LONG} block. No unit conversion: the
         * only annotation that ever scaled an INT64 on its way to a {@code LONG} block was {@code TIME}, which now
         * renders {@code DATE_NANOS} and scales on the temporal arm instead.
         *
         * @param encodeUnsigned when {@code true} the column is an {@code unsigned_long}; each value is sign-flip-encoded
         *                       ({@code value ^ 2^63}) before landing in the block, mirroring the indexing path so the
         *                       always-decoding output edge produces the true unsigned value.
         */
        private Block readLongColumn(ColumnReader cr, int maxDef, int rows, boolean encodeUnsigned) {
            long[] values = ValueArrays.longs(rows, maxDef > 0);
            BitSet isNull = maxDef > 0 ? new BitSet(rows) : null;
            boolean noNulls = true;
            for (int i = 0; i < rows; i++) {
                if (maxDef > 0 && cr.getCurrentDefinitionLevel() < maxDef) {
                    isNull.set(i);
                    noNulls = false;
                } else {
                    long value = cr.getLong();
                    values[i] = encodeUnsigned ? ParquetColumnDecoding.encodeUnsignedLong(value) : value;
                }
                cr.consume();
            }
            return ColumnBlockConversions.longColumn(blockFactory, values, rows, noNulls, false, isNull, false);
        }

        private Block readDoubleColumn(ColumnReader cr, ColumnInfo info, int rows) {
            LogicalTypeAnnotation logical = info.logicalType();
            if (logical instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation decimal) {
                return readDecimalAsDoubleColumn(cr, info, decimal.getScale(), rows);
            }
            if (logical instanceof LogicalTypeAnnotation.Float16LogicalTypeAnnotation) {
                return readFloat16Column(cr, info.maxDefLevel(), rows);
            }
            double[] values = ValueArrays.doubles(rows, info.maxDefLevel() > 0);
            BitSet isNull = info.maxDefLevel() > 0 ? new BitSet(rows) : null;
            boolean noNulls = true;
            boolean isFloat = info.parquetType() == PrimitiveType.PrimitiveTypeName.FLOAT;
            for (int i = 0; i < rows; i++) {
                if (info.maxDefLevel() > 0 && cr.getCurrentDefinitionLevel() < info.maxDefLevel()) {
                    isNull.set(i);
                    noNulls = false;
                } else {
                    values[i] = isFloat ? cr.getFloat() : cr.getDouble();
                }
                cr.consume();
            }
            return ColumnBlockConversions.doubleColumn(blockFactory, values, rows, noNulls, false, isNull, false);
        }

        private Block readDecimalAsDoubleColumn(ColumnReader cr, ColumnInfo info, int scale, int rows) {
            double[] values = ValueArrays.doubles(rows, info.maxDefLevel() > 0);
            BitSet isNull = info.maxDefLevel() > 0 ? new BitSet(rows) : null;
            boolean noNulls = true;
            for (int i = 0; i < rows; i++) {
                if (info.maxDefLevel() > 0 && cr.getCurrentDefinitionLevel() < info.maxDefLevel()) {
                    isNull.set(i);
                    noNulls = false;
                } else {
                    BigInteger unscaled = switch (info.parquetType()) {
                        case INT32 -> BigInteger.valueOf(cr.getInteger());
                        case INT64 -> BigInteger.valueOf(cr.getLong());
                        case BINARY, FIXED_LEN_BYTE_ARRAY -> ParquetColumnDecoding.unscaledToBigInteger(cr.getBinary().getBytes());
                        default -> throw new IllegalArgumentException("Unexpected DECIMAL backing type: " + info.parquetType());
                    };
                    values[i] = new java.math.BigDecimal(unscaled, scale).doubleValue();
                }
                cr.consume();
            }
            return ColumnBlockConversions.doubleColumn(blockFactory, values, rows, noNulls, false, isNull, false);
        }

        private Block readFloat16Column(ColumnReader cr, int maxDef, int rows) {
            double[] values = ValueArrays.doubles(rows, maxDef > 0);
            BitSet isNull = maxDef > 0 ? new BitSet(rows) : null;
            boolean noNulls = true;
            for (int i = 0; i < rows; i++) {
                if (maxDef > 0 && cr.getCurrentDefinitionLevel() < maxDef) {
                    isNull.set(i);
                    noNulls = false;
                } else {
                    byte[] bytes = cr.getBinary().getBytes();
                    values[i] = ParquetColumnDecoding.float16ToDouble(bytes, 0, bytes.length);
                }
                cr.consume();
            }
            return ColumnBlockConversions.doubleColumn(blockFactory, values, rows, noNulls, false, isNull, false);
        }

        private Block readBytesRefColumn(ColumnReader cr, ColumnInfo info, int rows, long byteHint) {
            ParquetColumnDecoding.IpDecode ipDecode = info.esqlType() == DataType.IP
                ? ParquetColumnDecoding.requireRawIpDecode(info)
                : null;
            boolean isUuid = ipDecode == null && info.logicalType() instanceof LogicalTypeAnnotation.UUIDLogicalTypeAnnotation;
            byte[] dst16 = ipDecode != null ? new byte[InetAddressPoint.BYTES] : null;
            BytesRef scratch = dst16 != null ? new BytesRef(dst16) : null;
            try (
                var builder = byteHint > 0
                    ? blockFactory.newBytesRefBlockBuilder(rows, byteHint)
                    : blockFactory.newBytesRefBlockBuilder(rows)
            ) {
                for (int i = 0; i < rows; i++) {
                    if (info.maxDefLevel() > 0 && cr.getCurrentDefinitionLevel() < info.maxDefLevel()) {
                        builder.appendNull();
                    } else {
                        byte[] bytes = cr.getBinary().getBytes();
                        if (ipDecode != null) {
                            ParquetColumnDecoding.encodeRawFlbaIp(ipDecode, bytes, 0, bytes.length, dst16);
                            builder.appendBytesRef(scratch);
                        } else if (isUuid) {
                            builder.appendBytesRef(new BytesRef(ParquetColumnDecoding.uuidText(bytes, 0, bytes.length)));
                        } else {
                            builder.appendBytesRef(Utf8Sanitizer.sanitize(new BytesRef(bytes)));
                        }
                    }
                    cr.consume();
                }
                return builder.build();
            }
        }

        private Block readDatetimeColumn(
            ColumnReader cr,
            ColumnInfo info,
            int rows,
            String columnName,
            @Nullable IntConsumer failedPositionSink
        ) {
            ParquetColumnDecoding.DatetimeDecode decode = ParquetColumnDecoding.datetimeDecodeFor(info);
            if (decode == ParquetColumnDecoding.DatetimeDecode.INT96) {
                return readInt96TimestampColumn(cr, info.maxDefLevel(), rows);
            }
            // Declared string->datetime coercion: a text column whose planner attribute is datetime parses each value
            // with the column's declared format (ISO default) via the shared scalar. A parse failure follows the read's
            // error policy through the shared onCoercionFailure chokepoint: fail_fast propagates, anything else nulls
            // the cell + warns — the same per-cell outcome as castBlock.
            boolean isStringCoercion = decode == ParquetColumnDecoding.DatetimeDecode.STRING_PARSE;
            boolean skipRow = failedPositionSink != null;
            long[] values = ValueArrays.longs(rows, info.maxDefLevel() > 0 || isStringCoercion);
            BitSet isNull = info.maxDefLevel() > 0 || isStringCoercion ? new BitSet(rows) : null;
            boolean noNulls = true;
            for (int i = 0; i < rows; i++) {
                if (info.maxDefLevel() > 0 && cr.getCurrentDefinitionLevel() < info.maxDefLevel()) {
                    isNull.set(i);
                    noNulls = false;
                } else if (isStringCoercion) {
                    try {
                        values[i] = DeclaredTypeCoercions.parseDatetimeMillis(
                            ParquetColumnDecoding.declaredTextOf(cr.getBinary(), info.logicalType()),
                            info.dateFormatter()
                        );
                    } catch (IllegalArgumentException | DateTimeException e) {
                        DeclaredTypeCoercions.onCoercionFailure(columnName, DataType.KEYWORD, DataType.DATETIME, e, coercionWarnings());
                        if (skipRow) failedPositionSink.accept(i);
                        isNull.set(i);
                        noNulls = false;
                    }
                } else {
                    values[i] = switch (decode) {
                        case DATE_DAYS -> ParquetColumnDecoding.dateDaysToMillis(cr.getInteger());
                        case INT32_EPOCH_MILLIS -> ParquetColumnDecoding.int32AsInferredLong(cr.getInteger(), info.logicalType());
                        case INT64_EPOCH_MILLIS -> ParquetColumnDecoding.int64AsMillis(cr.getLong(), info.logicalType());
                        case INT96, STRING_PARSE -> throw new AssertionError("handled before the loop: " + decode);
                    };
                }
                cr.consume();
            }
            return ColumnBlockConversions.longColumn(blockFactory, values, rows, noNulls, false, isNull, false);
        }

        /**
         * Reads an INT64 {@code TIMESTAMP(MICROS|NANOS)} column -- or a {@code TIME(MICROS|NANOS)}, whose value is a
         * nanosecond of day -- into a {@code DATE_NANOS} block.
         * {@code NANOS} passes through; {@code MICROS} is scaled ×1_000. A {@code MICROS} value whose scaled instant
         * would fall outside the representable {@code date_nanos} range (~1677-2262) has no nanosecond representation,
         * so it is emitted as null (with a single deduplicated warning) rather than silently wrapping around.
         */
        private Block readDateNanosColumn(ColumnReader cr, ColumnInfo info, int rows) {
            LogicalTypeAnnotation logical = info.logicalType();
            boolean micros = ParquetColumnDecoding.isMicrosTemporal(logical);
            long[] values = ValueArrays.longs(rows, info.maxDefLevel() > 0);
            BitSet isNull = info.maxDefLevel() > 0 ? new BitSet(rows) : null;
            boolean noNulls = true;
            boolean anyOverflow = false;
            for (int i = 0; i < rows; i++) {
                if (info.maxDefLevel() > 0 && cr.getCurrentDefinitionLevel() < info.maxDefLevel()) {
                    isNull.set(i);
                    noNulls = false;
                } else {
                    long raw = cr.getLong();
                    if (micros && ParquetColumnDecoding.microsOverflowsNanos(raw)) {
                        if (isNull == null) {
                            isNull = new BitSet(rows);
                        }
                        isNull.set(i);
                        // A dense column's array is uninitialized here, and this position is serialized whatever
                        // the mask says. Assigning costs one store per overflow; a condition covering the whole
                        // column would zero every dense MICROS column for an overflow that is rare.
                        values[i] = 0L;
                        noNulls = false;
                        anyOverflow = true;
                    } else {
                        values[i] = ParquetColumnDecoding.convertTemporalToNanos(raw, logical);
                    }
                }
                cr.consume();
            }
            if (anyOverflow) {
                ParquetColumnDecoding.warnTimestampOutOfRange(info, warningSink);
            }
            return ColumnBlockConversions.longColumn(blockFactory, values, rows, noNulls, false, isNull, false);
        }

        private Block readInt96TimestampColumn(ColumnReader cr, int maxDef, int rows) {
            long[] values = ValueArrays.longs(rows, maxDef > 0);
            BitSet isNull = maxDef > 0 ? new BitSet(rows) : null;
            boolean noNulls = true;
            for (int i = 0; i < rows; i++) {
                if (maxDef > 0 && cr.getCurrentDefinitionLevel() < maxDef) {
                    isNull.set(i);
                    noNulls = false;
                } else {
                    byte[] bytes = cr.getBinary().getBytes();
                    values[i] = ParquetColumnDecoding.int96ToEpochMillis(bytes, 0, bytes.length);
                }
                cr.consume();
            }
            return ColumnBlockConversions.longColumn(blockFactory, values, rows, noNulls, false, isNull, false);
        }

        @Override
        public void close() throws IOException {
            try {
                closePageColumnReaders();
            } finally {
                try {
                    if (rowGroup != null) {
                        rowGroup.close();
                        rowGroup = null;
                    }
                } finally {
                    reader.close();
                }
            }
        }
    }

}
