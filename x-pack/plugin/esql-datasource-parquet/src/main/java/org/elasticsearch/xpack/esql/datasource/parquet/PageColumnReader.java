/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.bytes.ByteBufferInputStream;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Dictionary;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.ValuesType;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV1;
import org.apache.parquet.column.page.DataPageV2;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.column.values.ValuesReader;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.PrimitiveType;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.BytesRefArray;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefArrayUtils;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.BytesRefVector;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.OrdinalBytesRefBlock;
import org.elasticsearch.compute.data.UninitializedArrays;
import org.elasticsearch.compute.data.Utf8Sanitizer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.IntConsumer;

/**
 * Page-level batch column reader that bypasses {@code ColumnReadStoreImpl} and works directly
 * with {@link PageReader} and {@link DataPage} objects. For each batch request, it:
 * <ol>
 *   <li>Reads data pages from the {@link PageReader}</li>
 *   <li>Splits V1/V2 pages into def-level and value streams</li>
 *   <li>Bulk-decodes def levels via {@link DefinitionLevelDecoder} → null {@link WordMask}</li>
 *   <li>Bulk-decodes values via {@link PlainValueDecoder} or {@link DictionaryValueDecoder}</li>
 *   <li>Assembles into ESQL {@link Block}s</li>
 * </ol>
 *
 * <p>Handles flat columns, and a child of an expanded list through {@link ChildPageReader}, whose rows are then the list's
 * entries and which is read without {@link RowRanges}. Other list columns must use the row-at-a-time path.
 *
 * <p>When {@link RowRanges} are provided, pages whose row span does not overlap the selected
 * ranges are skipped entirely in {@link #loadNextPage()}. This is a safety net for the
 * sequential builder path (when prefetch is unavailable and the builder cannot pre-filter
 * pages) and a no-op for the filtered builder path.
 *
 * <p>For dictionary-encoded BINARY/UTF8 columns, {@code readBytesBatch} takes an ordinal
 * fast path that emits an {@link OrdinalBytesRefBlock} so downstream {@code BlockHash} can
 * hash only the {@code k} dictionary entries instead of the {@code N} row values. Dictionary
 * bytes are copied into a {@link BytesRefArray} once per chunk, wrapped in one
 * {@link BytesRefVector} on the parent {@link BlockFactory}, and made thread-safe at birth
 * via {@link BytesRefVector#allowPassingToDifferentDriver()}. The reader holds the creation
 * ref; each emitted ordinal block {@code incRef}s the same vector. The shallow vector size is
 * charged to the root breaker, not a driver-local {@code LocalCircuitBreaker}. Pages can be
 * buffered and consumed on a different driver thread (see {@code AsyncExternalSourceOperatorFactory})
 * without per-batch wrappers. UUID-typed columns skip the ordinal path because their values
 * need per-row byte formatting that would have to be applied to dictionary entries instead.
 *
 * <p>The cached {@link BytesRefVector} is released when this reader's chunk changes
 * (currently never — chunk is fixed for the reader's lifetime, so this is defensive) or
 * when the reader is {@link #close() closed}. Closing is driven by
 * {@code OptimizedParquetColumnIterator}, which closes any previous readers when it
 * advances row groups (in {@code initColumnReaders}) and when the iterator itself is
 * closed. Emitted pages keep the vector alive through their own refs.
 *
 * <p>A dictionary-encoded chunk is not dictionary-encoded throughout: parquet-mr falls back to
 * PLAIN once the dictionary outgrows its size limit, so a high-cardinality column has a few
 * dictionary pages followed by PLAIN pages. A batch that starts on such a PLAIN page is read
 * exactly like a batch of a dictionary-less chunk. The one batch per chunk that meets the
 * switch mid-batch resolves its ordinal prefix through the dictionary and reads the remainder
 * via the materialized binary path.
 *
 * <p>Non-UUID PLAIN KEYWORD pages (required and optional) copy payloads into a packed dest and
 * validate UTF-8 there. While a batch is null-free, well-formed and within
 * {@link BlockFactory#maxPrimitiveArrayBytes()}, that dest is a {@link FlatBytesRefAccumulator}
 * whose arrays become the batch's {@code DirectBytesRefVector} without another copy; otherwise the
 * payloads are appended into a {@link BytesRefArray} via
 * {@link org.elasticsearch.compute.data.BytesRefArrayUtils} or a block builder. UUID, dictionary,
 * and fallback pages still materialize {@link BytesRef}s and copy before the next
 * {@code ensurePage()} reuses the decompress dest.
 */
final class PageColumnReader implements Releasable {

    private static final ByteBuffer EMPTY_BYTE_BUFFER = ByteBuffer.allocate(0).asReadOnlyBuffer();

    /** Survivors counted between density checks in {@link #survivorsAreDense}. */
    private static final int DENSITY_CHUNK = 256;

    private final PageReader pageReader;
    private final ColumnDescriptor descriptor;
    private final ColumnInfo info;
    /** The column's name in warnings and failures. */
    private final String name;
    private final RowRanges rowRanges;
    /** Set by the latest {@link #readSurvivors}: the bulk arm ran. */
    private boolean lastReadWasBulk;
    /** Per-value declared-coercion failure sink ({@code null} = strict); see the 6-arg constructor. */
    @Nullable
    private final SkipWarnings coercionWarnings;
    /** Relay for unconditional read-time notices that must survive execution away from the coordinator. */
    @Nullable
    private final Consumer<String> informationalWarningSink;
    /**
     * Per-batch row-drop sink for {@code skip_row} mode ({@code null} = not in skip_row mode).
     * Positions reported are relative to the current batch (0-based within {@link #readBatch}'s
     * {@code maxRows} window). Set via {@link #setFailedPositionSink} by the iterator after
     * constructing the reader.
     */
    @Nullable
    private IntConsumer failedPositionSink;
    @Nullable
    private OptimizedParquetColumnIterator.DeferredStrictErrors deferredStrictErrors;
    private final int maxDefLevel;
    private final int maxRepLevel;

    private Dictionary dictionary;
    private boolean dictionaryLoaded;

    /**
     * Cached dictionary of the current chunk as a thread-safe {@link BytesRefVector}. Built lazily
     * on the first ordinal batch and reused (via {@code incRef}) for every subsequent batch. A
     * defensive {@link #cachedDictVectorSource} reference guards against the (currently impossible)
     * case of the underlying {@link Dictionary} changing within a single reader's lifetime — if it
     * does, the old cache is released and rebuilt.
     */
    private BytesRefVector cachedDictVector;
    private Dictionary cachedDictVectorSource;
    /**
     * Decoded view of {@link DictionaryValueDecoder#getDictionaryBytesRefs} with each entry already
     * passed through {@link Utf8Sanitizer#sanitize} (for KEYWORD) or {@link ParquetColumnDecoding#encodeRawFlbaIp}
     * (for raw binary IP). Built once per {@link Dictionary} so the constant-ordinal path and
     * {@link #appendDictPrefix} never re-encode per row.
     */
    private BytesRef[] cachedSanitizedDict;
    private Dictionary cachedSanitizedDictSource;

    /** Whether batches record their dictionary ids, see {@link #recordDictionaryIds}. */
    private boolean recordIds;
    @Nullable
    private IntegerDictionaryIds.ChunkDictionary chunkDictionary;
    /** Ids of the batch being decoded, {@code null} when not recorded; see {@link IntegerDictionaryIds}. */
    @Nullable
    private int[] batchIds;
    private boolean batchHasPlainRows;
    @Nullable
    private IntegerDictionaryIds lastIds;

    /** Active decoder for the current data page; replaces boolean flags so DELTA_BA can never misroute to PLAIN. */
    enum ActiveDecoder {
        DICT,
        PLAIN,
        DELTA_BA,
        DELTA_BP,
        FALLBACK
    }

    private static final int DELTA_SLOW_CHUNK_BYTES = 256 * 1024;
    private static final String DELTA_SCRATCH_BREAKER_LABEL = "parquet delta_byte_array scratch";

    private final DefinitionLevelDecoder defDecoder = new DefinitionLevelDecoder();
    private final PlainValueDecoder plainDecoder = new PlainValueDecoder();
    private final DictionaryValueDecoder dictDecoder = new DictionaryValueDecoder();
    private final DeltaByteArrayDecoder deltaDecoder = new DeltaByteArrayDecoder();
    private final DeltaBinaryPackedDecoder deltaIntDecoder = new DeltaBinaryPackedDecoder();
    @Nullable
    private CircuitBreaker activeBreaker;
    private ValuesReader fallbackReader;
    private ActiveDecoder activeDecoder = ActiveDecoder.PLAIN;

    private final DecodeBuffers buffers;

    private ByteBuffer currentDefLevelBytes;
    private ByteBuffer currentValueBytes;
    private Encoding currentEncoding;
    private int currentPageValueCount;
    private int physicalPageValueCount;
    private int currentPageConsumed;
    private boolean currentPageIsV1;
    private long rowPositionInRowGroup;
    private boolean columnExhausted;

    /**
     * Source rows by which the physical cursor ({@link #rowPositionInRowGroup}) is ahead of the
     * caller's coordinate space. When {@link #loadNextPage()} skips a survivor-excluded page it can
     * jump the physical cursor PAST a {@link #skipRows} target; the surplus is recorded here and
     * credited against subsequent skip requests rather than being discarded (which would leave the
     * reader silently ahead and misread later survivor rows).
     *
     * <p>Only {@link #skipRows} spends this credit. Every batch decode goes through
     * {@link #decodeBatchAs}, which requires it to be zero and throws {@link IllegalStateException}
     * otherwise: a prejump only ever crosses
     * survivor-excluded pages, so the caller always reaches the next survivor through a {@code skipRows}
     * whose gap fully drains the surplus before any decode happens.
     */
    private long pendingPrejumped;

    PageColumnReader(PageReader pageReader, ColumnDescriptor descriptor, ColumnInfo info, RowRanges rowRanges) {
        this(pageReader, descriptor, info, rowRanges, null, null);
    }

    /**
     * @param coercionWarnings sink for per-value declared-coercion failures (nulled cell +
     *                         response Warning header), shared across the read so the warning cap
     *                         is per read. {@code null} = strict: a coercion failure propagates.
     * @param informationalWarningSink relay for unconditional read-time notices, or {@code null} to emit directly
     *                                 to the current thread's response headers
     */
    PageColumnReader(
        PageReader pageReader,
        ColumnDescriptor descriptor,
        ColumnInfo info,
        RowRanges rowRanges,
        @Nullable SkipWarnings coercionWarnings,
        @Nullable Consumer<String> informationalWarningSink
    ) {
        this(pageReader, descriptor, info, String.join(".", descriptor.getPath()), rowRanges, coercionWarnings, informationalWarningSink);
    }

    /**
     * A reader of a child of a list, named as a query names it. It takes any definition level from the maximum on for a
     * value, so the {@link ChildPageReader} it reads from has to be given a {@link MissingElements}, which refuses a level
     * above the maximum.
     */
    static PageColumnReader ofListChild(
        PageReader pageReader,
        ColumnDescriptor descriptor,
        ColumnInfo info,
        String name,
        @Nullable SkipWarnings coercionWarnings,
        @Nullable Consumer<String> informationalWarningSink
    ) {
        return ofListChild(pageReader, descriptor, info, name, coercionWarnings, informationalWarningSink, null);
    }

    /**
     * Variant of {@link #ofListChild} that binds {@code breaker} at construction so first-page
     * preload and initial skips admit decoder scratch against the real breaker before the first
     * {@code readBatch}.
     */
    static PageColumnReader ofListChild(
        PageReader pageReader,
        ColumnDescriptor descriptor,
        ColumnInfo info,
        String name,
        @Nullable SkipWarnings coercionWarnings,
        @Nullable Consumer<String> informationalWarningSink,
        @Nullable CircuitBreaker breaker
    ) {
        assert descriptor.getMaxRepetitionLevel() >= 1 : name + " is not below a list";
        assert descriptor.getMaxRepetitionLevel() <= 1 : name + " is below an inner list, so its values are not one per entry";
        return new PageColumnReader(pageReader, descriptor, info, name, null, coercionWarnings, informationalWarningSink, breaker);
    }

    private PageColumnReader(
        PageReader pageReader,
        ColumnDescriptor descriptor,
        ColumnInfo info,
        String name,
        @Nullable RowRanges rowRanges,
        @Nullable SkipWarnings coercionWarnings,
        @Nullable Consumer<String> informationalWarningSink
    ) {
        this(pageReader, descriptor, info, name, rowRanges, coercionWarnings, informationalWarningSink, null);
    }

    private PageColumnReader(
        PageReader pageReader,
        ColumnDescriptor descriptor,
        ColumnInfo info,
        String name,
        @Nullable RowRanges rowRanges,
        @Nullable SkipWarnings coercionWarnings,
        @Nullable Consumer<String> informationalWarningSink,
        @Nullable CircuitBreaker breaker
    ) {
        this.pageReader = pageReader;
        this.descriptor = descriptor;
        this.info = info;
        this.name = name;
        this.rowRanges = rowRanges;
        this.coercionWarnings = coercionWarnings;
        this.informationalWarningSink = informationalWarningSink;
        this.activeBreaker = breaker;
        if (breaker != null) {
            this.deltaDecoder.setActiveBreaker(breaker);
        }
        this.maxDefLevel = descriptor.getMaxDefinitionLevel();
        this.maxRepLevel = descriptor.getMaxRepetitionLevel();
        this.columnExhausted = false;
        this.rowPositionInRowGroup = 0;
        this.currentPageConsumed = 0;
        this.currentPageValueCount = 0;
        this.physicalPageValueCount = 0;
        this.buffers = new DecodeBuffers();
    }

    /**
     * Sets the per-batch row-drop sink used in {@code skip_row} mode. Must be called before
     * the first {@link #readBatch} call when the iterator holds a {@link
     * org.elasticsearch.xpack.esql.datasources.spi.ColumnarRowDropHelper}.
     */
    void setFailedPositionSink(@Nullable IntConsumer sink) {
        this.failedPositionSink = sink;
    }

    void setDeferredStrictErrors(@Nullable OptimizedParquetColumnIterator.DeferredStrictErrors deferredStrictErrors) {
        this.deferredStrictErrors = deferredStrictErrors;
    }

    private Block castBlockWithDeferredStrict(
        Block physical,
        DataType fileType,
        DataType declared,
        BlockFactory blockFactory,
        @Nullable int[] sourcePositions,
        int sourceOffset
    ) {
        try {
            return DeclaredTypeCoercions.castBlock(
                physical,
                fileType,
                declared,
                info.dateFormatter(),
                blockFactory,
                name,
                coercionWarnings,
                failedPositionSink
            );
        } catch (InvalidArgumentException e) {
            if (deferredStrictErrors == null || failedPositionSink != null || coercionWarnings != null) {
                throw e;
            }
            return deferredStrictErrors.recordAndCastValid(
                physical,
                fileType,
                declared,
                info.dateFormatter(),
                blockFactory,
                name,
                sourcePositions,
                sourceOffset,
                e
            );
        }
    }

    private Block datetimeBlockWithDeferredStrict(
        Block bytes,
        BlockFactory blockFactory,
        @Nullable int[] sourcePositions,
        int sourceOffset
    ) {
        try {
            return ParquetColumnDecoding.bytesBlockToDatetimeMillis(
                bytes,
                info.dateFormatter(),
                blockFactory,
                name,
                coercionWarnings,
                failedPositionSink
            );
        } catch (InvalidArgumentException e) {
            if (deferredStrictErrors == null || failedPositionSink != null || coercionWarnings != null) {
                throw e;
            }
            return deferredStrictErrors.recordAndParseDatetimeValid(
                bytes,
                info.dateFormatter(),
                blockFactory,
                name,
                sourcePositions,
                sourceOffset,
                e
            );
        }
    }

    /**
     * Makes each batch of a dictionary-encoded chunk record its {@link IntegerDictionaryIds}, read back through
     * {@link #dictionaryIds}, when {@link #hasIntegerDictionaryIds} holds for the column.
     */
    void recordDictionaryIds() {
        recordIds = hasIntegerDictionaryIds(info);
    }

    /**
     * Whether a pushed filter can be tested on the column's dictionary entries instead of its rows: a flat signed
     * INT32 read as integer or INT64 read as long, whose decoded values are the raw ones -- no declared cast, date
     * format, or unsigned, temporal or decimal annotation.
     */
    static boolean hasIntegerDictionaryIds(ColumnInfo info) {
        boolean rawSigned = info.logicalType() == null
            || (info.logicalType() instanceof LogicalTypeAnnotation.IntLogicalTypeAnnotation intType && intType.isSigned());
        return rawSigned
            && info.maxRepLevel() == 0
            && info.dateFormatter() == null
            && info.esqlType() == info.fileEsqlType()
            && ((info.esqlType() == DataType.INTEGER && info.parquetType() == PrimitiveType.PrimitiveTypeName.INT32)
                || (info.esqlType() == DataType.LONG && info.parquetType() == PrimitiveType.PrimitiveTypeName.INT64));
    }

    /** The dictionary ids of the last batch, when it emitted {@code block} and recorded them. */
    @Nullable
    IntegerDictionaryIds dictionaryIds(Block block) {
        return lastIds != null && lastIds.block() == block ? lastIds : null;
    }

    Block readBatch(int maxRows, BlockFactory blockFactory) {
        return readBatch(maxRows, blockFactory, null, 0);
    }

    private Block readBatch(int maxRows, BlockFactory blockFactory, @Nullable int[] sourcePositions, int sourceOffset) {
        // Declared-type coercion beyond the fused pairs: decode the column at the file's own type
        // with the arms below, then coerce the block to the declared type. Per-value failures
        // follow the read's error policy: a live coercionWarnings sink nulls the cell + emits a
        // response Warning, a null sink (fail_fast) fails the read.
        DataType declared = info.esqlType();
        DataType fileType = info.fileEsqlType();
        if (ParquetColumnDecoding.needsBlockCast(fileType, declared, info.dateFormatter() != null)) {
            Block physical = decodeBatchAs(fileType, maxRows, blockFactory, sourcePositions, sourceOffset);
            try {
                return castBlockWithDeferredStrict(physical, fileType, declared, blockFactory, sourcePositions, sourceOffset);
            } finally {
                physical.close();
            }
        }
        return decodeBatchAs(declared, maxRows, blockFactory, sourcePositions, sourceOffset);
    }

    /**
     * Decodes a batch at {@code type}. Every batch decode goes through here, each run of a sparse read
     * included, because the dictionary has to be loaded first -- a dictionary-encoded column whose
     * first read is a sparse one decodes against null otherwise -- and because the cursor must not be
     * ahead of the caller's position, which would read the wrong rows and undercount silently.
     */
    private Block decodeBatchAs(DataType type, int maxRows, BlockFactory blockFactory) {
        return decodeBatchAs(type, maxRows, blockFactory, null, 0);
    }

    private Block decodeBatchAs(DataType type, int maxRows, BlockFactory blockFactory, @Nullable int[] sourcePositions, int sourceOffset) {
        if (pendingPrejumped != 0) {
            throw new IllegalStateException(
                "batch decode called with " + pendingPrejumped + " banked pre-jump rows; physical cursor is ahead of logical position"
            );
        }
        loadDictionaryIfNeeded();
        return readBatchAs(type, maxRows, blockFactory, sourcePositions, sourceOffset);
    }

    private Block readBatchAs(DataType type, int maxRows, BlockFactory blockFactory, @Nullable int[] sourcePositions, int sourceOffset) {
        lastIds = null;
        batchHasPlainRows = false;
        batchIds = recordIds && dictionary != null ? chunkDictionary(blockFactory).ids(maxRows) : null;
        try {
            Block block = decodeAs(type, maxRows, blockFactory, sourcePositions, sourceOffset);
            if (batchIds != null) {
                lastIds = new IntegerDictionaryIds(block, chunkDictionary, batchIds, batchHasPlainRows);
            }
            return block;
        } finally {
            batchIds = null;
        }
    }

    private IntegerDictionaryIds.ChunkDictionary chunkDictionary(BlockFactory blockFactory) {
        if (chunkDictionary == null) {
            chunkDictionary = new IntegerDictionaryIds.ChunkDictionary(
                dictionary,
                info.esqlType() == DataType.LONG,
                blockFactory.breaker()
            );
        }
        assert chunkDictionary.dictionary() == dictionary : "a reader reads a single chunk";
        return chunkDictionary;
    }

    private Block decodeAs(DataType type, int maxRows, BlockFactory blockFactory, @Nullable int[] sourcePositions, int sourceOffset) {
        // WARNING: the dispatching logic below is duplicated in ParquetFormatReader#readColumnBlock
        // KEEP IN SYNC!
        return switch (type) {
            case BOOLEAN -> readBooleanBatch(maxRows, blockFactory);
            case INTEGER -> readIntBatch(maxRows, blockFactory);
            case LONG, UNSIGNED_LONG -> {
                if (info.parquetType() == PrimitiveType.PrimitiveTypeName.INT32) {
                    // The same shared predicate the baseline arm and the list arm ask; see isUnsignedInt32.
                    yield readInt32AsLongBatch(maxRows, blockFactory, ParquetColumnDecoding.isUnsignedInt32(info.logicalType()) == false);
                }
                // A 64-bit unsigned column maps to UNSIGNED_LONG, which ESQL stores sign-flip-encoded
                // (value ^ 2^63) so signed-long ordering matches unsigned ordering. The output edge always
                // decodes UNSIGNED_LONG blocks, so the read path must emit the encoded form here.
                yield readLongBatch(maxRows, blockFactory, type == DataType.UNSIGNED_LONG);
            }
            case DOUBLE -> readDoubleBatch(maxRows, blockFactory);
            case KEYWORD, TEXT -> readBytesBatch(maxRows, blockFactory, null);
            case IP -> readBytesBatch(maxRows, blockFactory, ParquetColumnDecoding.requireRawIpDecode(info));
            case DATETIME -> readDatetimeBatch(maxRows, blockFactory, sourcePositions, sourceOffset);
            case DATE_NANOS -> readDateNanosBatch(maxRows, blockFactory);
            default -> {
                skipRows(maxRows);
                yield blockFactory.newConstantNullBlock(maxRows);
            }
        };
    }

    /**
     * Filters a block to retain only the positions specified by {@code positions}.
     * On success the source block is closed and the caller owns the returned block. If allocation
     * of the replacement fails, ownership of {@code source} stays with the caller; if closing
     * {@code source} fails after allocation, the replacement is closed and the close failure is
     * rethrown with {@code source} already released. Callers that hold {@code source} in an owned
     * array should use {@link #filterBlockKeepSource} and replace the slot before closing
     * {@code source}.
     *
     * @param source        the block to filter
     * @param positions     the positions to retain (ascending, no duplicates)
     * @param survivorCount the number of valid entries in {@code positions}
     * @param blockFactory  the factory used to create replacement blocks
     * @return a new block containing only the selected positions
     */
    static Block filterBlock(Block source, int[] positions, int survivorCount, BlockFactory blockFactory) {
        Block filtered = filterBlockKeepSource(source, positions, survivorCount, blockFactory);
        if (filtered != source) {
            ParquetReadFailures.closeConsumedOrReleaseReplacement(filtered, source);
        }
        return filtered;
    }

    /**
     * Allocates and returns a filtered copy of {@code source} without closing {@code source} (or
     * returns {@code source} itself when all positions survive). Callers that own {@code source} in
     * an array or local variable record the replacement before closing {@code source}, so a release
     * failure on {@code source} never re-closes {@code source} or leaks the replacement.
     */
    static Block filterBlockKeepSource(Block source, int[] positions, int survivorCount, BlockFactory blockFactory) {
        if (survivorCount == source.getPositionCount()) {
            return source;
        }
        if (survivorCount == 0) {
            return blockFactory.newConstantNullBlock(0);
        }
        if (positions.length != survivorCount) {
            positions = Arrays.copyOf(positions, survivorCount);
        }
        return source instanceof OrdinalBytesRefBlock ordinal
            ? filterOrdinal(ordinal, positions, blockFactory)
            : source.filter(false, positions);
    }

    /**
     * Filters {@code source}, always taking ownership of {@code source}: on any
     * {@link RuntimeException} or {@link Error} during filtering, {@code source} is closed with
     * the failure preserved; if closing {@code source} fails after allocation, the replacement is
     * closed and the close failure is rethrown without double-closing {@code source}.
     */
    static Block filterAndRelease(Block source, int[] positions, int survivorCount, BlockFactory blockFactory) {
        Block filtered;
        try {
            filtered = filterBlockKeepSource(source, positions, survivorCount, blockFactory);
        } catch (RuntimeException | Error e) {
            ParquetReadFailures.closePreservingCause(e, source);
            throw e;
        }
        if (filtered != source) {
            ParquetReadFailures.closeConsumedOrReleaseReplacement(filtered, source);
        }
        return filtered;
    }

    /**
     * Filters an ordinal block. Survivors that each hold the same single value become a constant
     * block, as {@link #buildOrdinalResult} does for a batch, even when rows that were filtered out
     * are null; a constant holds no dictionary ref, so the dictionary size does not matter. Otherwise,
     * when the survivors are dense over the dictionary ({@link OrdinalBytesRefBlock#isDense}), only
     * the ordinals are filtered and the dictionary vector, which every batch of the column chunk
     * shares, is kept. {@link OrdinalBytesRefBlock#filter} would copy every surviving value's bytes
     * instead, which is what a sparse result gets: consumers with a dictionary fast path (hashing,
     * per-entry evaluation, lookups) do work proportional to the dictionary, which only pays off
     * when dense, and a sparse filtered block is cheap to copy.
     * Leaves {@code source} open; on a throw nothing has been taken from it.
     */
    private static Block filterOrdinal(OrdinalBytesRefBlock source, int[] positions, BlockFactory blockFactory) {
        BytesRefVector dictionary = source.getDictionaryVector();
        IntBlock sourceOrdinals = source.getOrdinalsBlock();
        int constantOrdinal = constantOrdinal(sourceOrdinals, positions);
        if (constantOrdinal >= 0) {
            // newConstantBytesRefBlockWith deep-copies the value, so the block holds no dictionary ref.
            return blockFactory.newConstantBytesRefBlockWith(dictionary.getBytesRef(constantOrdinal, new BytesRef()), positions.length);
        }
        if (survivorsAreDense(sourceOrdinals, positions, dictionary.getPositionCount()) == false) {
            return source.filter(false, positions);
        }
        IntBlock ordinals = sourceOrdinals.filter(false, positions);
        // Nothing below can throw, so the dictionary ref is handed to the result as soon as it is taken.
        dictionary.incRef();
        return new OrdinalBytesRefBlock(ordinals, dictionary);
    }

    /**
     * Whether the non-null values at {@code positions} are dense over the dictionary, counting
     * values as {@link OrdinalBytesRefBlock#isDense()} counts a whole block's: a null takes a position
     * but gives a dictionary fast path nothing to work on. The count is checked against the threshold
     * between fixed-size chunks rather than per survivor, so the counting loop keeps no exit branch,
     * yet stops once dense survivors settle the answer instead of scanning all of them.
     */
    private static boolean survivorsAreDense(IntBlock ordinals, int[] positions, int dictionarySize) {
        if (ordinals.asVector() != null) {
            return OrdinalBytesRefBlock.isDense(positions.length, dictionarySize);
        }
        long values = 0;
        for (int start = 0; start < positions.length; start += DENSITY_CHUNK) {
            int end = Math.min(start + DENSITY_CHUNK, positions.length);
            for (int i = start; i < end; i++) {
                values += ordinals.getValueCount(positions[i]);
            }
            if (OrdinalBytesRefBlock.isDense(values, dictionarySize)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Returns the ordinal every position holds when each holds exactly one value and it is the same,
     * or {@code -1}. The source block may have nulls or multivalues at positions that were filtered out.
     */
    private static int constantOrdinal(IntBlock ordinals, int[] positions) {
        int first = -1;
        for (int position : positions) {
            if (ordinals.getValueCount(position) != 1) {
                return -1;
            }
            int ordinal = ordinals.getInt(ordinals.getFirstValueIndex(position));
            if (first == -1) {
                first = ordinal;
            } else if (ordinal != first) {
                return -1;
            }
        }
        return first;
    }

    /**
     * Survivor fraction of a batch at or above which {@link #readSurvivors} bulk-decodes.
     * Per-run decode is ahead at about 1% survivors; bulk is ahead from about 10% on
     * (4k-row shuffled pages). Below this, and for a single contiguous run at any density,
     * per-run stays.
     */
    static final int BULK_DECODE_MIN_SURVIVOR_PERCENT = 10;

    /**
     * Decodes the surviving rows of one two-phase batch, or the selected rows of a standard batch
     * under row ranges. Per-run ({@link #readBatchSparse}) when
     * survivors are rare, form one run, this reader skips pages, or the decode could fail or warn on
     * a row the filter already dropped ({@link ParquetColumnDecoding#decodeCanFailOrWarn}). Otherwise
     * one bulk decode of the batch and a filter ({@link #readBatchFiltered}), which casts after selection.
     *
     * <p>Bulk is safe only when {@link #rowRanges} is null or {@link RowRanges#isAll()}. A filtered
     * page store omits gaps, and the positions are source coordinates.
     */
    Block readSurvivors(int sourceRows, BlockFactory blockFactory, int[] positions, int count) {
        lastReadWasBulk = preferBulkDecode(rowRanges == null || rowRanges.isAll(), info, sourceRows, positions, count);
        // The batches read below are filtered or concatenated into new blocks, which no ids could be looked up by.
        boolean record = recordIds;
        recordIds = false;
        try {
            if (lastReadWasBulk) {
                return readBatchFiltered(sourceRows, blockFactory, positions, count);
            }
            return readBatchSparse(sourceRows, blockFactory, positions, count);
        } finally {
            recordIds = record;
        }
    }

    /** Whether the latest {@link #readSurvivors} took the bulk arm. */
    boolean lastReadWasBulk() {
        return lastReadWasBulk;
    }

    /**
     * Whether {@link #readSurvivors} should bulk-decode this batch. Package-visible so tests can
     * pin the choice without a reader.
     */
    static boolean preferBulkDecode(boolean allPagesPresent, ColumnInfo info, int sourceRows, int[] positions, int count) {
        if (allPagesPresent == false || positions == null || count <= 1 || sourceRows <= 0) {
            return false;
        }
        if ((long) count * 100 < (long) sourceRows * BULK_DECODE_MIN_SURVIVOR_PERCENT) {
            return false;
        }
        // One run is already a single decode of exactly the survivors.
        if (positions[count - 1] - positions[0] == count - 1) {
            return false;
        }
        return ParquetColumnDecoding.decodeCanFailOrWarn(info) == false;
    }

    /**
     * Reads a batch and filters it to retain only the surviving positions.
     * When all rows survive, delegates directly to {@link #readBatch}. When none
     * survive, skips the rows and returns an empty constant null block.
     *
     * <p>A column that needs a declared-type cast is decoded at the file's type, filtered, and only
     * then cast, so the cast costs survivors rather than the whole batch and a value the filter
     * rejects is never converted: under a strict policy it does not fail the read, and under a
     * lenient one it does not produce a warning. Cast failures are therefore reported in survivor
     * coordinates. Callers ({@link #readSurvivors} and late materialization) do not arm
     * {@link #failedPositionSink}, or read partial row ranges, which never take this path.
     * Columns read without a page reader (LIST columns) do not come through here and are still
     * cast before the filter, as are casts fused into the decode itself (see
     * {@link DeclaredTypeCoercions#fusedInDecode(DataType, DataType, boolean)}, e.g. string to datetime).
     *
     * @param maxRows           the total number of rows in the batch
     * @param blockFactory      the factory used to create blocks
     * @param survivorPositions the positions that survived filtering (ascending, no duplicates)
     * @param survivorCount     the number of valid entries in {@code survivorPositions}
     * @return a block containing only the surviving rows
     */
    Block readBatchFiltered(int maxRows, BlockFactory blockFactory, int[] survivorPositions, int survivorCount) {
        if (survivorCount == maxRows) {
            return readBatch(maxRows, blockFactory);
        }
        if (survivorCount == 0) {
            skipRows(maxRows);
            return blockFactory.newConstantNullBlock(0);
        }
        DataType declared = info.esqlType();
        DataType fileType = info.fileEsqlType();
        boolean castSurvivors = ParquetColumnDecoding.needsBlockCast(fileType, declared, info.dateFormatter() != null);
        assert castSurvivors == false || failedPositionSink == null : "cast failures would be reported in survivor coordinates";
        Block full = castSurvivors ? decodeBatchAs(fileType, maxRows, blockFactory) : readBatch(maxRows, blockFactory);
        Block survivors = filterAndRelease(full, survivorPositions, survivorCount, blockFactory);
        if (castSurvivors == false) {
            return survivors;
        }
        try {
            return castBlockWithDeferredStrict(survivors, fileType, declared, blockFactory, survivorPositions, 0);
        } finally {
            survivors.close();
        }
    }

    /**
     * Reads only the rows at the given positions within a batch of {@code sourceRows} total
     * rows, interleaving {@link #skipRows} with per-run decodes. Produces exactly
     * {@code survivorCount} output rows. Unlike {@link #readBatchFiltered}, this method is
     * safe when the reader has {@link RowRanges} that cause page skipping in
     * {@link #loadNextPage()}, because every skip/read call advances the reader's cursor
     * in the same sequential order as a plain read — no post-read coordinate translation
     * is needed. Failed rows are reported at their output positions.
     *
     * @param sourceRows        total rows in the source batch (defines the coordinate space)
     * @param blockFactory      factory for block construction
     * @param survivorPositions ascending positions of rows to read (in {@code [0, sourceRows)})
     * @param survivorCount     number of valid entries in {@code survivorPositions}
     * @return a block with exactly {@code survivorCount} positions
     */
    Block readBatchSparse(int sourceRows, BlockFactory blockFactory, int[] survivorPositions, int survivorCount) {
        assert survivorCount <= sourceRows : "survivorCount [" + survivorCount + "] > sourceRows [" + sourceRows + "]";
        assert survivorCount <= survivorPositions.length
            : "survivorCount [" + survivorCount + "] > array length [" + survivorPositions.length + "]";
        assert survivorCount == 0 || survivorPositions[survivorCount - 1] < sourceRows
            : "survivor position ["
                + (survivorCount > 0 ? survivorPositions[survivorCount - 1] : -1)
                + "] >= sourceRows ["
                + sourceRows
                + "]";

        if (survivorCount == 0) {
            skipRows(sourceRows);
            return blockFactory.newConstantNullBlock(0);
        }
        if (survivorCount == sourceRows) {
            return readBatch(sourceRows, blockFactory);
        }

        // Fast path: all survivors are contiguous — single skip/read/skip, no chunk list.
        if (survivorPositions[survivorCount - 1] - survivorPositions[0] == survivorCount - 1) {
            int leadingGap = survivorPositions[0];
            if (leadingGap > 0) {
                skipRows(leadingGap);
            }
            Block result = readBatch(survivorCount, blockFactory, survivorPositions, 0);
            int trailing = sourceRows - survivorPositions[survivorCount - 1] - 1;
            if (trailing > 0) {
                try {
                    skipRows(trailing);
                } catch (Throwable skipEx) {
                    ParquetReadFailures.closePreservingCause(skipEx, result);
                    throw skipEx;
                }
            }
            return result;
        }

        // General path: decompose survivorPositions into (skip, read) runs of contiguous positions,
        // one small Block per run, combined at the end.
        //
        // The coercion is decided here and applied to the joined block, not inside each run, because a
        // run here is often one row. Runs are read in ascending position order, so joining then
        // converting gives the same values in the same order as converting each run. Under a strict
        // policy the same value fails, after the whole batch has decoded rather than at its own run.
        DataType declared = info.esqlType();
        DataType fileType = info.fileEsqlType();
        boolean coerceOnce = ParquetColumnDecoding.needsBlockCast(fileType, declared, info.dateFormatter() != null);

        List<Block> chunks = new ArrayList<>();
        int cursor = 0;
        int runStart = 0;

        try {
            while (runStart < survivorCount) {
                int pos = survivorPositions[runStart];
                int gap = pos - cursor;
                if (gap > 0) {
                    skipRows(gap);
                    cursor += gap;
                }

                // Find the end of the contiguous run
                int runEnd = runStart + 1;
                while (runEnd < survivorCount && survivorPositions[runEnd] == survivorPositions[runEnd - 1] + 1) {
                    runEnd++;
                }
                int runLength = runEnd - runStart;

                if (coerceOnce) {
                    chunks.add(decodeBatchAs(fileType, runLength, blockFactory, survivorPositions, runStart));
                } else {
                    // A run reports its failed rows from its own first one: shift them to the output's positions.
                    IntConsumer sink = failedPositionSink;
                    int offset = runStart;
                    failedPositionSink = sink == null ? null : p -> sink.accept(offset + p);
                    try {
                        chunks.add(readBatch(runLength, blockFactory, survivorPositions, runStart));
                    } finally {
                        failedPositionSink = sink;
                    }
                }
                cursor += runLength;
                runStart = runEnd;
            }

            // Skip any trailing rows after the last survivor
            int trailing = sourceRows - cursor;
            if (trailing > 0) {
                skipRows(trailing);
            }
        } catch (RuntimeException | Error e) {
            for (Block chunk : chunks) {
                ParquetReadFailures.closePreservingCause(e, chunk);
            }
            throw e;
        }

        Block joined;
        try {
            if (chunks.size() == 1) {
                joined = chunks.get(0);
                chunks.clear();
            } else {
                // Exact-count guard: the sparse loop must have decoded exactly survivorCount rows across
                // the chunks. This caught a real page-skip miscount and stays local to this path because
                // the gather path in ParquetColumnExtractor has no such fixed 1:1 relationship.
                assert sumPositions(chunks) == survivorCount : "chunk total " + sumPositions(chunks) + " != expected " + survivorCount;
                joined = concatAndRelease(chunks, blockFactory);
            }
        } catch (RuntimeException | Error e) {
            for (Block chunk : chunks) {
                ParquetReadFailures.closePreservingCause(e, chunk);
            }
            throw e;
        }

        if (coerceOnce == false) {
            return joined;
        }
        try {
            return castBlockWithDeferredStrict(joined, fileType, declared, blockFactory, survivorPositions, 0);
        } finally {
            joined.close();
        }
    }

    static Block concatAndRelease(List<Block> chunks, BlockFactory blockFactory) {
        Releasable[] consumed = chunks.size() > 1 ? chunks.toArray(Releasable[]::new) : null;
        Block joined = BlockChunks.concatKeepInputs(chunks, blockFactory);
        chunks.clear();
        if (consumed != null) {
            ParquetReadFailures.closeConsumedOrReleaseReplacement(joined, consumed);
        }
        return joined;
    }

    private static int sumPositions(List<Block> chunks) {
        int total = 0;
        for (Block b : chunks) {
            total += b.getPositionCount();
        }
        return total;
    }

    private void loadDictionaryIfNeeded() {
        if (dictionaryLoaded) {
            return;
        }
        dictionaryLoaded = true;
        DictionaryPage dictPage = pageReader.readDictionaryPage();
        if (dictPage != null) {
            dictionary = dictPage.decode(descriptor);
        }
    }

    private boolean ensurePage() {
        if (columnExhausted) {
            return false;
        }
        if (currentPageConsumed < currentPageValueCount) {
            return true;
        }
        return loadNextPage();
    }

    @Nullable
    private PrefetchedPageReader prefetchedPageReaderOrNull() {
        return maxRepLevel == 0 && pageReader instanceof PrefetchedPageReader p ? p : null;
    }

    private void finishCurrentPageRemainder() {
        if (physicalPageValueCount > 0 && currentPageConsumed < physicalPageValueCount) {
            int remainder = physicalPageValueCount - currentPageConsumed;
            if (remainder > 0) {
                int nonNullSkipped = defDecoder.skip(remainder);
                skipValues(nonNullSkipped);
                rowPositionInRowGroup += remainder;
                currentPageConsumed = physicalPageValueCount;
                if (activeDecoder == ActiveDecoder.DELTA_BA) {
                    deltaDecoder.requireExhausted();
                }
            }
        }
    }

    private void clearCurrentPage() {
        currentPageValueCount = 0;
        physicalPageValueCount = 0;
        currentPageConsumed = 0;
        currentDefLevelBytes = null;
        currentValueBytes = null;
        deltaDecoder.clear();
        deltaIntDecoder.clearInput();
        fallbackReader = null;
        activeDecoder = ActiveDecoder.PLAIN;
    }

    private static final long NO_SKIP_TARGET = -1L;

    private enum PrefetchSkipOutcome {
        EXHAUSTED,
        DISCARDED,
        REACHED_TARGET,
        READ_PAGE
    }

    private PrefetchSkipOutcome trySkipNextPrefetchedPage(PrefetchedPageReader prefetched, long skipTarget) {
        PrefetchedPageReader.PageHeaderMeta meta = prefetched.peekNextPageMeta();
        if (meta == null) {
            columnExhausted = true;
            clearCurrentPage();
            return PrefetchSkipOutcome.EXHAUSTED;
        }
        if (meta.rowCount() > 0) {
            long pageStart = Math.max(meta.firstRowIndex(), rowPositionInRowGroup);
            long pageEnd = pageStart + meta.rowCount();
            if ((rowRanges != null && rowRanges.overlaps(pageStart, pageEnd) == false)
                || (skipTarget != NO_SKIP_TARGET && pageEnd <= skipTarget)) {
                rowPositionInRowGroup = pageEnd;
                prefetched.discardNextPage();
                clearCurrentPage();
                return PrefetchSkipOutcome.DISCARDED;
            }
            if (skipTarget != NO_SKIP_TARGET && pageStart >= skipTarget) {
                rowPositionInRowGroup = pageStart;
                return PrefetchSkipOutcome.REACHED_TARGET;
            }
        }
        return PrefetchSkipOutcome.READ_PAGE;
    }

    private boolean loadNextPage() {
        finishCurrentPageRemainder();
        clearCurrentPage();
        PrefetchedPageReader prefetched = (rowRanges != null && rowRanges.isAll() == false) ? prefetchedPageReaderOrNull() : null;
        while (true) {
            if (prefetched != null) {
                PrefetchSkipOutcome outcome = trySkipNextPrefetchedPage(prefetched, NO_SKIP_TARGET);
                if (outcome == PrefetchSkipOutcome.EXHAUSTED) {
                    return false;
                }
                if (outcome == PrefetchSkipOutcome.DISCARDED) {
                    continue;
                }
            }
            DataPage page = pageReader.readPage();
            if (page == null) {
                columnExhausted = true;
                clearCurrentPage();
                return false;
            }

            page.getFirstRowIndex().ifPresent(firstRow -> {
                if (firstRow > rowPositionInRowGroup) {
                    rowPositionInRowGroup = firstRow;
                }
            });

            int pageRowCount = page.getValueCount();

            if (rowRanges != null && rowRanges.overlaps(rowPositionInRowGroup, rowPositionInRowGroup + pageRowCount) == false) {
                rowPositionInRowGroup += pageRowCount;
                continue;
            }

            currentPageValueCount = pageRowCount;
            physicalPageValueCount = pageRowCount;
            currentPageConsumed = 0;

            if (page instanceof DataPageV1 v1) {
                currentPageIsV1 = true;
                currentEncoding = v1.getValueEncoding();
                splitV1Page(v1);
            } else if (page instanceof DataPageV2 v2) {
                currentPageIsV1 = false;
                currentEncoding = v2.getDataEncoding();
                splitV2Page(v2);
            } else {
                throw new IllegalArgumentException("Unexpected page type: " + page.getClass().getName());
            }

            initDecoders();
            return true;
        }
    }

    private void splitV1Page(DataPageV1 v1) {
        try {
            ByteBuffer pageBytes = v1.getBytes().toByteBuffer().order(ByteOrder.LITTLE_ENDIAN);

            if (maxDefLevel > 0) {
                int dlStart = pageBytes.position();
                int dlLength = pageBytes.getInt();
                currentDefLevelBytes = pageBytes.slice(dlStart, Integer.BYTES + dlLength).order(ByteOrder.LITTLE_ENDIAN);

                int valueStart = dlStart + Integer.BYTES + dlLength;
                int valueLen = pageBytes.limit() - valueStart;
                currentValueBytes = pageBytes.slice(valueStart, valueLen).order(ByteOrder.LITTLE_ENDIAN);
            } else {
                currentDefLevelBytes = null;
                currentValueBytes = pageBytes;
            }
        } catch (IOException e) {
            throw ParquetReadFailures.wrap(e, "Failed to read V1 page bytes");
        }
    }

    private void splitV2Page(DataPageV2 v2) {
        try {
            if (maxDefLevel > 0) {
                BytesInput dlInput = v2.getDefinitionLevels();
                currentDefLevelBytes = dlInput.toByteBuffer();
            } else {
                currentDefLevelBytes = null;
            }
            currentValueBytes = v2.getData().toByteBuffer();
        } catch (IOException e) {
            throw ParquetReadFailures.wrap(e, "Failed to read V2 page bytes");
        }
    }

    private void initDecoders() {
        if (maxDefLevel > 0 && currentDefLevelBytes != null) {
            defDecoder.init(currentDefLevelBytes, maxDefLevel, currentPageIsV1);
        } else {
            defDecoder.init(EMPTY_BYTE_BUFFER.duplicate(), 0, false);
        }

        deltaIntDecoder.clearInput();
        if (currentEncoding.usesDictionary()) {
            activeDecoder = ActiveDecoder.DICT;
            deltaDecoder.clear();
            fallbackReader = null;
            dictDecoder.init(currentValueBytes);
        } else if (currentEncoding == Encoding.PLAIN || currentEncoding == Encoding.BIT_PACKED) {
            activeDecoder = ActiveDecoder.PLAIN;
            deltaDecoder.clear();
            fallbackReader = null;
            plainDecoder.init(currentValueBytes);
        } else if (currentEncoding == Encoding.DELTA_BYTE_ARRAY && info.parquetType() == PrimitiveType.PrimitiveTypeName.BINARY) {
            PrefetchedPageReader prefetched = prefetchedPageReaderOrNull();
            ParquetDecodeBudget budget = prefetched == null ? ParquetDecodeBudget.NOOP : prefetched.decodeBudget();
            CircuitBreaker breaker = activeBreaker != null ? activeBreaker : (prefetched != null ? prefetched.breaker() : null);
            if (deltaDecoder.init(currentValueBytes, currentPageValueCount, maxDefLevel == 0, name, budget, breaker)) {
                activeDecoder = ActiveDecoder.DELTA_BA;
                fallbackReader = null;
            } else {
                initFallbackDecoder();
            }
        } else if (currentEncoding == Encoding.DELTA_BINARY_PACKED && isDeltaIntType()) {
            deltaDecoder.clear();
            boolean isInt64 = info.parquetType() == PrimitiveType.PrimitiveTypeName.INT64;
            if (deltaIntDecoder.init(currentValueBytes, isInt64, physicalPageValueCount)) {
                activeDecoder = ActiveDecoder.DELTA_BP;
                fallbackReader = null;
            } else {
                initFallbackDecoder();
            }
        } else {
            deltaDecoder.clear();
            initFallbackDecoder();
        }
    }

    private boolean isDeltaIntType() {
        PrimitiveType.PrimitiveTypeName type = info.parquetType();
        return type == PrimitiveType.PrimitiveTypeName.INT32 || type == PrimitiveType.PrimitiveTypeName.INT64;
    }

    private void initFallbackDecoder() {
        activeDecoder = ActiveDecoder.FALLBACK;
        try {
            // Safe to alias currentValueBytes: fallback readers only consume the stream during this page
            // (loadNextPage clears them before reading the next page), and readBinariesDispatch/readInt96Values
            // copy out via Binary#getBytes().
            fallbackReader = initFallbackReader(currentEncoding, descriptor, currentPageValueCount, currentValueBytes);
        } catch (IOException e) {
            throw ParquetReadFailures.wrap(e, "Failed to init fallback decoder for encoding " + currentEncoding);
        }
    }

    static ValuesReader initFallbackReader(Encoding encoding, ColumnDescriptor descriptor, int valueCount, ByteBuffer valueBytes)
        throws IOException {
        ValuesReader reader = encoding.getValuesReader(descriptor, ValuesType.VALUES);
        reader.initFromPage(valueCount, ByteBufferInputStream.wrap(valueBytes.duplicate()));
        return reader;
    }

    @Nullable
    ValuesReader fallbackReaderForTest() {
        return fallbackReader;
    }

    ActiveDecoder activeDecoderForTest() {
        return activeDecoder;
    }

    /** How many positions are left in the current page, loading the next one when it is used up; 0 after the last. */
    int positionsLeftInPage() {
        while (ensurePage()) {
            if (availableInPage() > 0) {
                return availableInPage();
            }
        }
        return 0;
    }

    private int availableInPage() {
        return currentPageValueCount - currentPageConsumed;
    }

    /** Whether the current page still has positions to decode, so that its bytes are still needed. */
    boolean holdsPage() {
        return availableInPage() > 0;
    }

    private void advancePosition(int count) {
        currentPageConsumed += count;
        rowPositionInRowGroup += count;
        if (activeDecoder == ActiveDecoder.DELTA_BA && currentPageConsumed == physicalPageValueCount) {
            deltaDecoder.requireExhausted();
        }
    }

    void skipRows(int count) {
        // Guard non-positive counts before the credit block below: a negative count would make
        // Math.min(pendingPrejumped, count) negative, so `pendingPrejumped -= credited` would inflate
        // the banked surplus instead of spending it, leaving the reader permanently ahead of the caller.
        if (count <= 0) {
            return;
        }
        // The physical cursor may already be ahead of the caller (a previous skip jumped a
        // survivor-excluded page past its target). Spend that credit before touching the cursor,
        // so a skip that lands entirely within the pre-jumped span is a no-op on the decoder.
        if (pendingPrejumped > 0) {
            long credited = Math.min(pendingPrejumped, count);
            pendingPrejumped -= credited;
            count -= (int) credited; // safe: credited <= count (int), so no overflow
            if (count == 0) {
                return;
            }
        }
        // target must be computed after the credit block above: the banking below
        // (pendingPrejumped += rowPositionInRowGroup - target) is only correct when
        // target measures how far the caller wants to advance from the current cursor.
        long target = rowPositionInRowGroup + count;
        PrefetchedPageReader prefetched = prefetchedPageReaderOrNull();
        while (rowPositionInRowGroup < target) {
            if (currentPageConsumed >= currentPageValueCount && prefetched != null && columnExhausted == false) {
                finishCurrentPageRemainder();
                if (rowPositionInRowGroup >= target) {
                    pendingPrejumped += rowPositionInRowGroup - target;
                    break;
                }
                PrefetchSkipOutcome outcome = trySkipNextPrefetchedPage(prefetched, target);
                if (outcome == PrefetchSkipOutcome.EXHAUSTED) {
                    break;
                }
                if (outcome == PrefetchSkipOutcome.DISCARDED) {
                    if (rowPositionInRowGroup >= target) {
                        pendingPrejumped += rowPositionInRowGroup - target;
                        break;
                    }
                    continue;
                }
                if (outcome == PrefetchSkipOutcome.REACHED_TARGET) {
                    pendingPrejumped += rowPositionInRowGroup - target;
                    break;
                }
            }
            boolean hasPage = ensurePage();
            if (rowPositionInRowGroup >= target) {
                // ensurePage advanced past target via a firstRowIndex / excluded-page jump in
                // loadNextPage (page-filtered prefetch with a survivor-range gap wider than
                // `count`). Falling through would compute a negative fromPage and corrupt decoder /
                // page-consumed state. Bank the surplus so the next skip credits it instead of the
                // physical cursor advancing again, since the caller still counts those source rows.
                pendingPrejumped += rowPositionInRowGroup - target;
                break;
            }
            if (hasPage == false) {
                break;
            }
            int fromPage = (int) Math.min(target - rowPositionInRowGroup, availableInPage());
            int nonNullSkipped = defDecoder.skip(fromPage);
            skipValues(nonNullSkipped);
            advancePosition(fromPage);
        }
    }

    private void skipValues(int nonNullCount) {
        if (nonNullCount == 0) {
            return;
        }
        switch (activeDecoder) {
            case DICT -> dictDecoder.skip(nonNullCount);
            case PLAIN -> skipPlainValues(nonNullCount);
            case DELTA_BA -> deltaDecoder.skip(nonNullCount);
            case DELTA_BP -> deltaIntDecoder.skip(nonNullCount);
            case FALLBACK -> fallbackReader.skip(nonNullCount);
        }
    }

    private void skipPlainValues(int count) {
        switch (info.parquetType()) {
            case INT32 -> plainDecoder.skipInts(count);
            case INT64 -> plainDecoder.skipLongs(count);
            case FLOAT -> plainDecoder.skipFloats(count);
            case DOUBLE -> plainDecoder.skipDoubles(count);
            case BOOLEAN -> plainDecoder.skipBooleans(count);
            case BINARY -> plainDecoder.skipBinaries(count);
            case FIXED_LEN_BYTE_ARRAY -> plainDecoder.skipFixedBinaries(count, descriptor.getPrimitiveType().getTypeLength());
            case INT96 -> plainDecoder.skipFixedBinaries(count, 12);
            default -> throw new IllegalArgumentException("Unsupported Parquet type for skip: " + info.parquetType());
        }
    }

    private void readIntsDispatch(int[] values, int offset, int count) {
        readIntsDispatch(values, offset, count, null);
    }

    /** As above, also leaving each value's dictionary id ({@code -1} off dictionary pages) in {@code ids}, when given. */
    private void readIntsDispatch(int[] values, int offset, int count, @Nullable int[] ids) {
        switch (activeDecoder) {
            case DICT -> dictDecoder.readInts(values, offset, count, dictionary, ids);
            case PLAIN -> {
                markPlainIds(ids, offset, count);
                plainDecoder.readInts(values, offset, count);
            }
            case DELTA_BP -> {
                markPlainIds(ids, offset, count);
                deltaIntDecoder.readInts(values, offset, count);
            }
            case FALLBACK -> {
                markPlainIds(ids, offset, count);
                for (int i = 0; i < count; i++) {
                    values[offset + i] = fallbackReader.readInteger();
                }
            }
            case DELTA_BA -> throw new AssertionError("DELTA_BA decoder cannot be active for INT32 column " + name);
        }
    }

    private void readLongsDispatch(long[] values, int offset, int count) {
        readLongsDispatch(values, offset, count, null);
    }

    /** As {@link #readIntsDispatch(int[], int, int, int[])}, for longs. */
    private void readLongsDispatch(long[] values, int offset, int count, @Nullable int[] ids) {
        switch (activeDecoder) {
            case DICT -> dictDecoder.readLongs(values, offset, count, dictionary, ids);
            case PLAIN -> {
                markPlainIds(ids, offset, count);
                plainDecoder.readLongs(values, offset, count);
            }
            case DELTA_BP -> {
                markPlainIds(ids, offset, count);
                deltaIntDecoder.readLongs(values, offset, count);
            }
            case FALLBACK -> {
                markPlainIds(ids, offset, count);
                for (int i = 0; i < count; i++) {
                    values[offset + i] = fallbackReader.readLong();
                }
            }
            case DELTA_BA -> throw new AssertionError("DELTA_BA decoder cannot be active for INT64 column " + name);
        }
    }

    private void markPlainIds(@Nullable int[] ids, int offset, int count) {
        if (ids != null) {
            Arrays.fill(ids, offset, offset + count, -1);
            batchHasPlainRows = true;
        }
    }

    private void readFloatsDispatch(double[] values, int offset, int count) {
        switch (activeDecoder) {
            case DICT -> dictDecoder.readFloats(values, offset, count, dictionary);
            case PLAIN -> plainDecoder.readFloats(values, offset, count);
            case FALLBACK -> {
                for (int i = 0; i < count; i++) {
                    values[offset + i] = fallbackReader.readFloat();
                }
            }
            case DELTA_BA -> throw new AssertionError("DELTA_BA decoder cannot be active for FLOAT column " + name);
            case DELTA_BP -> throw new AssertionError("DELTA_BP decoder cannot be active for FLOAT column " + name);
        }
    }

    private void readDoublesDispatch(double[] values, int offset, int count) {
        switch (activeDecoder) {
            case DICT -> dictDecoder.readDoubles(values, offset, count, dictionary);
            case PLAIN -> plainDecoder.readDoubles(values, offset, count);
            case FALLBACK -> {
                for (int i = 0; i < count; i++) {
                    values[offset + i] = fallbackReader.readDouble();
                }
            }
            case DELTA_BA -> throw new AssertionError("DELTA_BA decoder cannot be active for DOUBLE column " + name);
            case DELTA_BP -> throw new AssertionError("DELTA_BP decoder cannot be active for DOUBLE column " + name);
        }
    }

    private void readBooleansDispatch(boolean[] values, int offset, int count) {
        switch (activeDecoder) {
            case DICT -> dictDecoder.readBooleans(values, offset, count, dictionary);
            case PLAIN -> plainDecoder.readBooleans(values, offset, count);
            case FALLBACK -> {
                for (int i = 0; i < count; i++) {
                    values[offset + i] = fallbackReader.readBoolean();
                }
            }
            case DELTA_BA -> throw new AssertionError("DELTA_BA decoder cannot be active for BOOLEAN column " + name);
            case DELTA_BP -> throw new AssertionError("DELTA_BP decoder cannot be active for BOOLEAN column " + name);
        }
    }

    private void readBinariesDispatch(BytesRef[] values, int offset, int count) {
        switch (activeDecoder) {
            case DICT -> dictDecoder.readBinaries(values, offset, count, dictionary);
            case DELTA_BA -> deltaDecoder.readBinaries(values, offset, count);
            case DELTA_BP -> throw new AssertionError("DELTA_BP decoder cannot be active for BINARY column " + name);
            case FALLBACK -> {
                for (int i = 0; i < count; i++) {
                    org.apache.parquet.io.api.Binary bin = fallbackReader.readBytes();
                    byte[] bytes = bin.getBytes();
                    values[offset + i] = new BytesRef(bytes, 0, bytes.length);
                }
            }
            case PLAIN -> {
                if (descriptor.getPrimitiveType().getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY) {
                    plainDecoder.readFixedBinaries(values, offset, count, descriptor.getPrimitiveType().getTypeLength());
                } else {
                    plainDecoder.readBinaries(values, offset, count);
                }
            }
        }
    }

    // --- Boolean ---

    private Block readBooleanBatch(int maxRows, BlockFactory blockFactory) {
        boolean[] values = ValueArrays.booleans(maxRows, maxDefLevel > 0);
        if (maxDefLevel == 0) {
            int produced = readNonNullBooleans(values, 0, maxRows);
            Block constant = ConstantBlockDetection.tryConstantBoolean(values, produced, blockFactory);
            if (constant != null) return constant;
            if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
            return blockFactory.newBooleanArrayVector(values, produced).asBlock();
        }
        WordMask nulls = buffers.nullsMask(maxRows);
        int produced = 0;
        int remaining = maxRows;
        while (remaining > 0 && ensurePage()) {
            int fromPage = Math.min(remaining, availableInPage());
            int nonNull = defDecoder.readBatch(fromPage, nulls, produced);
            readBooleanValues(values, nulls, produced, fromPage, nonNull);
            advancePosition(fromPage);
            produced += fromPage;
            remaining -= fromPage;
        }
        if (nulls.isEmpty()) {
            Block constant = ConstantBlockDetection.tryConstantBoolean(values, produced, blockFactory);
            if (constant != null) return constant;
            if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
            return blockFactory.newBooleanArrayVector(values, produced).asBlock();
        }
        Block allNull = ConstantBlockDetection.tryAllNull(nulls.toBitSet(), produced, blockFactory);
        if (allNull != null) {
            return allNull;
        }
        if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
        return blockFactory.newBooleanArrayBlock(values, produced, null, nulls.toBitSet(), Block.MvOrdering.UNORDERED);
    }

    private int readNonNullBooleans(boolean[] values, int offset, int maxRows) {
        int produced = 0;
        int remaining = maxRows;
        while (remaining > 0 && ensurePage()) {
            int fromPage = Math.min(remaining, availableInPage());
            readBooleansDispatch(values, offset + produced, fromPage);
            advancePosition(fromPage);
            produced += fromPage;
            remaining -= fromPage;
        }
        return produced;
    }

    private void readBooleanValues(boolean[] values, WordMask nulls, int offset, int totalRows, int nonNullCount) {
        if (nonNullCount == 0) {
            return;
        }
        if (nonNullCount == totalRows) {
            readBooleansDispatch(values, offset, nonNullCount);
            return;
        }
        boolean[] packed = UninitializedArrays.newBooleanArray(nonNullCount);
        readBooleansDispatch(packed, 0, nonNullCount);
        scatter(packed, values, nulls, offset, totalRows);
    }

    // --- Int ---

    private Block readIntBatch(int maxRows, BlockFactory blockFactory) {
        int[] values = ValueArrays.ints(maxRows, maxDefLevel > 0);
        if (maxDefLevel == 0) {
            int produced = readNonNullInts(values, 0, maxRows);
            Block constant = ConstantBlockDetection.tryConstantInt(values, produced, blockFactory);
            if (constant != null) return constant;
            if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
            return blockFactory.newIntArrayVector(values, produced).asBlock();
        }
        WordMask nulls = buffers.nullsMask(maxRows);
        int produced = 0;
        int remaining = maxRows;
        while (remaining > 0 && ensurePage()) {
            int fromPage = Math.min(remaining, availableInPage());
            int nonNull = defDecoder.readBatch(fromPage, nulls, produced);
            readIntValues(values, nulls, produced, fromPage, nonNull);
            advancePosition(fromPage);
            produced += fromPage;
            remaining -= fromPage;
        }
        if (nulls.isEmpty()) {
            Block constant = ConstantBlockDetection.tryConstantInt(values, produced, blockFactory);
            if (constant != null) return constant;
            if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
            return blockFactory.newIntArrayVector(values, produced).asBlock();
        }
        Block allNull = ConstantBlockDetection.tryAllNull(nulls.toBitSet(), produced, blockFactory);
        if (allNull != null) {
            return allNull;
        }
        if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
        return blockFactory.newIntArrayBlock(values, produced, null, nulls.toBitSet(), Block.MvOrdering.UNORDERED);
    }

    private int readNonNullInts(int[] values, int offset, int maxRows) {
        int produced = 0;
        int remaining = maxRows;
        while (remaining > 0 && ensurePage()) {
            int fromPage = Math.min(remaining, availableInPage());
            readIntsDispatch(values, offset + produced, fromPage, batchIds);
            advancePosition(fromPage);
            produced += fromPage;
            remaining -= fromPage;
        }
        return produced;
    }

    private void readIntValues(int[] values, WordMask nulls, int offset, int totalRows, int nonNullCount) {
        if (nonNullCount == 0) {
            return;
        }
        if (nonNullCount == totalRows) {
            readIntsDispatch(values, offset, nonNullCount, batchIds);
            return;
        }
        int[] packed = UninitializedArrays.newIntArray(nonNullCount);
        int[] packedIds = packedIds(nonNullCount);
        readIntsDispatch(packed, 0, nonNullCount, packedIds);
        scatter(packed, values, nulls, offset, totalRows);
        scatterIds(packedIds, nulls, offset, totalRows);
    }

    @Nullable
    private int[] packedIds(int nonNullCount) {
        return batchIds == null ? null : UninitializedArrays.newIntArray(nonNullCount);
    }

    private void scatterIds(@Nullable int[] packedIds, WordMask nulls, int offset, int totalRows) {
        if (packedIds != null) {
            scatter(packedIds, batchIds, nulls, offset, totalRows);
        }
    }

    // --- Long ---

    /**
     * Reads a Parquet INT64 column into a {@code LONG}/{@code UNSIGNED_LONG} block. No unit conversion, for the
     * reason given on {@link ParquetFormatReader}'s {@code readLongColumn}: {@code TIME} was the only annotation
     * that scaled here and it renders {@code DATE_NANOS} now.
     *
     * @param encodeUnsigned when {@code true} the column is an {@code unsigned_long}; the decoded values are sign-flip-encoded
     *                       ({@code value ^ 2^63}) in place before constant detection and block creation, mirroring the indexing
     *                       path so the always-decoding output edge produces the true unsigned value. Encoding before constant
     *                       detection keeps a constant {@code unsigned_long} column correctly encoded.
     */
    private Block readLongBatch(int maxRows, BlockFactory blockFactory, boolean encodeUnsigned) {
        long[] values = ValueArrays.longs(maxRows, maxDefLevel > 0);
        if (maxDefLevel == 0) {
            int produced = readNonNullLongs(values, 0, maxRows);
            if (encodeUnsigned) {
                ParquetColumnDecoding.encodeUnsignedLongInPlace(values, produced);
            }
            Block constant = ConstantBlockDetection.tryConstantLong(values, produced, blockFactory);
            if (constant != null) return constant;
            if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
            return blockFactory.newLongArrayVector(values, produced).asBlock();
        }
        WordMask nulls = buffers.nullsMask(maxRows);
        int produced = 0;
        int remaining = maxRows;
        while (remaining > 0 && ensurePage()) {
            int fromPage = Math.min(remaining, availableInPage());
            int nonNull = defDecoder.readBatch(fromPage, nulls, produced);
            readLongValues(values, nulls, produced, fromPage, nonNull);
            advancePosition(fromPage);
            produced += fromPage;
            remaining -= fromPage;
        }
        if (encodeUnsigned) {
            ParquetColumnDecoding.encodeUnsignedLongInPlace(values, produced);
        }
        if (nulls.isEmpty()) {
            Block constant = ConstantBlockDetection.tryConstantLong(values, produced, blockFactory);
            if (constant != null) return constant;
            if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
            return blockFactory.newLongArrayVector(values, produced).asBlock();
        }
        Block allNull = ConstantBlockDetection.tryAllNull(nulls.toBitSet(), produced, blockFactory);
        if (allNull != null) {
            return allNull;
        }
        if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
        return blockFactory.newLongArrayBlock(values, produced, null, nulls.toBitSet(), Block.MvOrdering.UNORDERED);
    }

    private int readNonNullLongs(long[] values, int offset, int maxRows) {
        int produced = 0;
        int remaining = maxRows;
        while (remaining > 0 && ensurePage()) {
            int fromPage = Math.min(remaining, availableInPage());
            readLongsDispatch(values, offset + produced, fromPage, batchIds);
            advancePosition(fromPage);
            produced += fromPage;
            remaining -= fromPage;
        }
        return produced;
    }

    private void readLongValues(long[] values, WordMask nulls, int offset, int totalRows, int nonNullCount) {
        if (nonNullCount == 0) {
            return;
        }
        if (nonNullCount == totalRows) {
            readLongsDispatch(values, offset, nonNullCount, batchIds);
            return;
        }
        long[] packed = UninitializedArrays.newLongArray(nonNullCount);
        int[] packedIds = packedIds(nonNullCount);
        readLongsDispatch(packed, 0, nonNullCount, packedIds);
        scatter(packed, values, nulls, offset, totalRows);
        scatterIds(packedIds, nulls, offset, totalRows);
    }

    // --- Int32 widened to Long ---

    private Block readInt32AsLongBatch(int maxRows, BlockFactory blockFactory, boolean signed) {
        long[] values = ValueArrays.longs(maxRows, maxDefLevel > 0);
        if (maxDefLevel == 0) {
            int produced = readNonNullInt32AsLong(values, 0, maxRows, signed);
            Block constant = ConstantBlockDetection.tryConstantLong(values, produced, blockFactory);
            if (constant != null) return constant;
            if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
            return blockFactory.newLongArrayVector(values, produced).asBlock();
        }
        WordMask nulls = buffers.nullsMask(maxRows);
        int produced = 0;
        int remaining = maxRows;
        while (remaining > 0 && ensurePage()) {
            int fromPage = Math.min(remaining, availableInPage());
            int nonNull = defDecoder.readBatch(fromPage, nulls, produced);
            readInt32AsLongValues(values, nulls, produced, fromPage, nonNull, signed);
            advancePosition(fromPage);
            produced += fromPage;
            remaining -= fromPage;
        }
        if (nulls.isEmpty()) {
            Block constant = ConstantBlockDetection.tryConstantLong(values, produced, blockFactory);
            if (constant != null) return constant;
            if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
            return blockFactory.newLongArrayVector(values, produced).asBlock();
        }
        Block allNull = ConstantBlockDetection.tryAllNull(nulls.toBitSet(), produced, blockFactory);
        if (allNull != null) {
            return allNull;
        }
        if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
        return blockFactory.newLongArrayBlock(values, produced, null, nulls.toBitSet(), Block.MvOrdering.UNORDERED);
    }

    private int readNonNullInt32AsLong(long[] values, int offset, int maxRows, boolean signed) {
        int produced = 0;
        int remaining = maxRows;
        while (remaining > 0 && ensurePage()) {
            int fromPage = Math.min(remaining, availableInPage());
            int[] intValues = buffers.ints(fromPage);
            readIntsDispatch(intValues, 0, fromPage);
            for (int i = 0; i < fromPage; i++) {
                values[offset + produced + i] = signed ? intValues[i] : Integer.toUnsignedLong(intValues[i]);
            }
            advancePosition(fromPage);
            produced += fromPage;
            remaining -= fromPage;
        }
        return produced;
    }

    private void readInt32AsLongValues(long[] values, WordMask nulls, int offset, int totalRows, int nonNullCount, boolean signed) {
        if (nonNullCount == 0) {
            return;
        }
        int[] intPacked = buffers.ints(nonNullCount);
        readIntsDispatch(intPacked, 0, nonNullCount);
        if (nonNullCount == totalRows) {
            for (int i = 0; i < nonNullCount; i++) {
                values[offset + i] = signed ? intPacked[i] : Integer.toUnsignedLong(intPacked[i]);
            }
        } else {
            int pi = 0;
            for (int i = 0; i < totalRows; i++) {
                if (nulls.get(offset + i) == false) {
                    int packed = intPacked[pi++];
                    values[offset + i] = signed ? packed : Integer.toUnsignedLong(packed);
                }
            }
        }
    }

    // --- Double ---

    private Block readDoubleBatch(int maxRows, BlockFactory blockFactory) {
        LogicalTypeAnnotation logical = info.logicalType();
        if (logical instanceof LogicalTypeAnnotation.DecimalLogicalTypeAnnotation decimal) {
            return readDecimalAsDoubleBatch(maxRows, decimal.getScale(), blockFactory);
        }
        if (logical instanceof LogicalTypeAnnotation.Float16LogicalTypeAnnotation) {
            return readFloat16Batch(maxRows, blockFactory);
        }
        boolean isFloat = info.parquetType() == PrimitiveType.PrimitiveTypeName.FLOAT;
        double[] values = ValueArrays.doubles(maxRows, maxDefLevel > 0);
        if (maxDefLevel == 0) {
            int produced = readNonNullDoubles(values, 0, maxRows, isFloat);
            Block constant = ConstantBlockDetection.tryConstantDouble(values, produced, blockFactory);
            if (constant != null) return constant;
            if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
            return blockFactory.newDoubleArrayVector(values, produced).asBlock();
        }
        WordMask nulls = buffers.nullsMask(maxRows);
        int produced = 0;
        int remaining = maxRows;
        while (remaining > 0 && ensurePage()) {
            int fromPage = Math.min(remaining, availableInPage());
            int nonNull = defDecoder.readBatch(fromPage, nulls, produced);
            readDoubleValues(values, nulls, produced, fromPage, nonNull, isFloat);
            advancePosition(fromPage);
            produced += fromPage;
            remaining -= fromPage;
        }
        if (nulls.isEmpty()) {
            Block constant = ConstantBlockDetection.tryConstantDouble(values, produced, blockFactory);
            if (constant != null) return constant;
            if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
            return blockFactory.newDoubleArrayVector(values, produced).asBlock();
        }
        Block allNull = ConstantBlockDetection.tryAllNull(nulls.toBitSet(), produced, blockFactory);
        if (allNull != null) {
            return allNull;
        }
        if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
        return blockFactory.newDoubleArrayBlock(values, produced, null, nulls.toBitSet(), Block.MvOrdering.UNORDERED);
    }

    private int readNonNullDoubles(double[] values, int offset, int maxRows, boolean isFloat) {
        int produced = 0;
        int remaining = maxRows;
        while (remaining > 0 && ensurePage()) {
            int fromPage = Math.min(remaining, availableInPage());
            if (isFloat) {
                readFloatsDispatch(values, offset + produced, fromPage);
            } else {
                readDoublesDispatch(values, offset + produced, fromPage);
            }
            advancePosition(fromPage);
            produced += fromPage;
            remaining -= fromPage;
        }
        return produced;
    }

    private void readDoubleValues(double[] values, WordMask nulls, int offset, int totalRows, int nonNullCount, boolean isFloat) {
        if (nonNullCount == 0) {
            return;
        }
        if (nonNullCount == totalRows) {
            if (isFloat) {
                readFloatsDispatch(values, offset, nonNullCount);
            } else {
                readDoublesDispatch(values, offset, nonNullCount);
            }
            return;
        }
        double[] packed = UninitializedArrays.newDoubleArray(nonNullCount);
        if (isFloat) {
            readFloatsDispatch(packed, 0, nonNullCount);
        } else {
            readDoublesDispatch(packed, 0, nonNullCount);
        }
        scatter(packed, values, nulls, offset, totalRows);
    }

    private Block readDecimalAsDoubleBatch(int maxRows, int scale, BlockFactory blockFactory) {
        double[] values = ValueArrays.doubles(maxRows, maxDefLevel > 0);
        if (maxDefLevel == 0) {
            int produced = 0;
            int remaining = maxRows;
            while (remaining > 0 && ensurePage()) {
                int fromPage = Math.min(remaining, availableInPage());
                readDecimalValues(values, produced, fromPage, scale);
                advancePosition(fromPage);
                produced += fromPage;
                remaining -= fromPage;
            }
            Block constant = ConstantBlockDetection.tryConstantDouble(values, produced, blockFactory);
            if (constant != null) return constant;
            if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
            return blockFactory.newDoubleArrayVector(values, produced).asBlock();
        }
        WordMask nulls = buffers.nullsMask(maxRows);
        int produced = 0;
        int remaining = maxRows;
        while (remaining > 0 && ensurePage()) {
            int fromPage = Math.min(remaining, availableInPage());
            int nonNull = defDecoder.readBatch(fromPage, nulls, produced);
            if (nonNull > 0) {
                if (nonNull == fromPage) {
                    readDecimalValues(values, produced, nonNull, scale);
                } else {
                    double[] packed = UninitializedArrays.newDoubleArray(nonNull);
                    readDecimalValues(packed, 0, nonNull, scale);
                    scatter(packed, values, nulls, produced, fromPage);
                }
            }
            advancePosition(fromPage);
            produced += fromPage;
            remaining -= fromPage;
        }
        if (nulls.isEmpty()) {
            Block constant = ConstantBlockDetection.tryConstantDouble(values, produced, blockFactory);
            if (constant != null) return constant;
            if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
            return blockFactory.newDoubleArrayVector(values, produced).asBlock();
        }
        Block allNull = ConstantBlockDetection.tryAllNull(nulls.toBitSet(), produced, blockFactory);
        if (allNull != null) {
            return allNull;
        }
        if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
        return blockFactory.newDoubleArrayBlock(values, produced, null, nulls.toBitSet(), Block.MvOrdering.UNORDERED);
    }

    private void readDecimalValues(double[] values, int offset, int count, int scale) {
        int[] intScratch = (info.parquetType() == PrimitiveType.PrimitiveTypeName.INT32) ? new int[1] : null;
        long[] longScratch = (info.parquetType() == PrimitiveType.PrimitiveTypeName.INT64) ? new long[1] : null;
        BytesRef[] binScratch = (intScratch == null && longScratch == null) ? new BytesRef[1] : null;
        for (int i = 0; i < count; i++) {
            BigInteger unscaled = switch (info.parquetType()) {
                case INT32 -> {
                    readIntsDispatch(intScratch, 0, 1);
                    yield BigInteger.valueOf(intScratch[0]);
                }
                case INT64 -> {
                    readLongsDispatch(longScratch, 0, 1);
                    yield BigInteger.valueOf(longScratch[0]);
                }
                case BINARY, FIXED_LEN_BYTE_ARRAY -> {
                    readBinariesDispatch(binScratch, 0, 1);
                    BytesRef raw = binScratch[0];
                    // An empty unscaled value reads as 0 rather than failing, as in the baseline reader and stats.
                    yield ParquetColumnDecoding.unscaledToBigInteger(raw.bytes, raw.offset, raw.length);
                }
                default -> throw new IllegalArgumentException("Unexpected DECIMAL backing type: " + info.parquetType());
            };
            values[offset + i] = new BigDecimal(unscaled, scale).doubleValue();
        }
    }

    private Block readFloat16Batch(int maxRows, BlockFactory blockFactory) {
        double[] values = ValueArrays.doubles(maxRows, maxDefLevel > 0);
        if (maxDefLevel == 0) {
            int produced = 0;
            int remaining = maxRows;
            while (remaining > 0 && ensurePage()) {
                int fromPage = Math.min(remaining, availableInPage());
                readFloat16Values(values, produced, fromPage);
                advancePosition(fromPage);
                produced += fromPage;
                remaining -= fromPage;
            }
            Block constant = ConstantBlockDetection.tryConstantDouble(values, produced, blockFactory);
            if (constant != null) return constant;
            if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
            return blockFactory.newDoubleArrayVector(values, produced).asBlock();
        }
        WordMask nulls = buffers.nullsMask(maxRows);
        int produced = 0;
        int remaining = maxRows;
        while (remaining > 0 && ensurePage()) {
            int fromPage = Math.min(remaining, availableInPage());
            int nonNull = defDecoder.readBatch(fromPage, nulls, produced);
            if (nonNull > 0) {
                if (nonNull == fromPage) {
                    readFloat16Values(values, produced, nonNull);
                } else {
                    double[] packed = UninitializedArrays.newDoubleArray(nonNull);
                    readFloat16Values(packed, 0, nonNull);
                    scatter(packed, values, nulls, produced, fromPage);
                }
            }
            advancePosition(fromPage);
            produced += fromPage;
            remaining -= fromPage;
        }
        if (nulls.isEmpty()) {
            Block constant = ConstantBlockDetection.tryConstantDouble(values, produced, blockFactory);
            if (constant != null) return constant;
            if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
            return blockFactory.newDoubleArrayVector(values, produced).asBlock();
        }
        Block allNull = ConstantBlockDetection.tryAllNull(nulls.toBitSet(), produced, blockFactory);
        if (allNull != null) {
            return allNull;
        }
        if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
        return blockFactory.newDoubleArrayBlock(values, produced, null, nulls.toBitSet(), Block.MvOrdering.UNORDERED);
    }

    private void readFloat16Values(double[] values, int offset, int count) {
        BytesRef[] binaries = new BytesRef[count];
        readBinariesDispatch(binaries, 0, count);
        for (int i = 0; i < count; i++) {
            BytesRef raw = binaries[i];
            values[offset + i] = ParquetColumnDecoding.float16ToDouble(raw.bytes, raw.offset, raw.length);
        }
    }

    // --- BytesRef (KEYWORD/TEXT/IP) ---

    private Block readBytesBatch(int maxRows, BlockFactory blockFactory, @Nullable ParquetColumnDecoding.IpDecode ipDecode) {
        activeBreaker = blockFactory.breaker();
        deltaDecoder.setActiveBreaker(activeBreaker);
        boolean isUuid = ipDecode == null && info.logicalType() instanceof LogicalTypeAnnotation.UUIDLogicalTypeAnnotation;
        // Dictionary-encoded chunk: emit an OrdinalBytesRefBlock so downstream BlockHash can
        // hash only k dictionary entries instead of N row values. Skip for UUID, where each
        // value needs per-row byte formatting that the ordinal path does not perform.
        // A batch that starts on a page past the writer's dictionary-to-PLAIN fallback cannot
        // use ordinals: read it like a dictionary-less chunk so it keeps the flat/direct path.
        // ensurePage() only loads the page the batch would read first anyway; nothing is consumed. An empty batch
        // skips the peek: it reads nothing, and loading a page could still move the row position under RowRanges.
        if (dictionary != null && isUuid == false && (maxRows == 0 || ensurePage() == false || currentEncoding.usesDictionary())) {
            return readBytesBatchAsOrdinals(maxRows, blockFactory, ipDecode);
        }
        if (maxDefLevel == 0) {
            return readRequiredBytesBatch(maxRows, blockFactory, isUuid, ipDecode);
        }
        return readOptionalBytesBatch(maxRows, blockFactory, isUuid, ipDecode);
    }

    /**
     * Reads a batch of a required BINARY column. A batch is in one of three states:
     * <ul>
     *   <li><b>constant</b>: every value so far equals {@code constant}; nothing is stored per value, and a
     *       batch that ends here becomes a constant block.</li>
     *   <li><b>flat</b>: the values sit in {@code flat}, whose arrays become a {@code DirectBytesRefVector}
     *       without another copy. Well-formed PLAIN and {@code DELTA_BYTE_ARRAY} chunks are decoded straight into it.</li>
     *   <li><b>slow</b>: the values sit in a {@link BytesRefArray}. A batch moves here, once and for good, when a
     *       chunk is neither PLAIN nor {@code DELTA_BYTE_ARRAY} (UUID, IP, dictionary, or the fallback reader), when it
     *       holds malformed UTF-8 that has to be sanitized, or when the flat arrays would grow past
     *       {@link BlockFactory#maxPrimitiveArrayBytes()}.</li>
     * </ul>
     * While a batch is still empty or constant, the flat tail is a scratch buffer for the next PLAIN or
     * {@code DELTA_BYTE_ARRAY} chunk, as the per-chunk packed buffer was before, so a constant batch stays constant
     * however large it is.
     */
    private Block readRequiredBytesBatch(
        int maxRows,
        BlockFactory blockFactory,
        boolean isUuid,
        @Nullable ParquetColumnDecoding.IpDecode ipDecode
    ) {
        FlatBytesRefAccumulator flat = new FlatBytesRefAccumulator(maxRows, blockFactory.maxPrimitiveArrayBytes());
        BytesRefArray array = null;
        BytesRef constant = null;
        int produced = 0;
        int remaining = maxRows;
        try {
            while (remaining > 0 && ensurePage()) {
                int fromPage = Math.min(remaining, availableInPage());
                if (isUuid == false && canBulkAppendPlain()) {
                    assert ipDecode == null;
                    if (fromPage > 0) {
                        int[] ends = buffers.ends(fromPage);
                        assert ends.length >= fromPage;
                        int off = 0;
                        int chunkBytes = 0;
                        byte[] bytes = null;
                        boolean haveFlatChunk = false;
                        boolean rewound = false;
                        if (array == null && plainDecoder.hasArray()) {
                            assert flat.isEmpty() || (constant == null && flat.count() == produced);
                            int chunkStartPos = plainDecoder.position();
                            int avail = availableInPage();
                            long bound = Math.max(0L, (long) plainDecoder.remainingBytes() - (long) Integer.BYTES * avail);
                            long meanTotal = (bound * fromPage + avail - 1L) / avail;
                            int initialEst = (int) Math.min(Integer.MAX_VALUE, Math.min(bound, meanTotal + (meanTotal >>> 4) + 64L));
                            if (flat.isEmpty() == false) {
                                initialEst = flat.clampToRemainingCap(initialEst);
                            }
                            off = flat.reserve(initialEst);
                            int copied = plainDecoder.copyPlainPayloads(flat.bytes(), off, ends, 0, fromPage);
                            while (copied < fromPage) {
                                int copiedBytes = copied == 0 ? 0 : ends[copied - 1];
                                int nextLength = plainDecoder.peekNextLength();
                                if (flat.isEmpty() == false && flat.fits((long) copiedBytes + nextLength) == false) {
                                    plainDecoder.seek(chunkStartPos);
                                    rewound = true;
                                    break;
                                }
                                flat.growTail(copiedBytes, nextLength);
                                copied = plainDecoder.copyPlainPayloads(flat.bytes(), off, ends, copied, fromPage);
                            }
                            if (rewound == false) {
                                chunkBytes = ends[fromPage - 1];
                                bytes = flat.bytes();
                                haveFlatChunk = true;
                            }
                        }
                        if (haveFlatChunk == false) {
                            chunkBytes = plainDecoder.plainPayloadBytes(fromPage);
                            if (array == null && rewound == false && (flat.isEmpty() || flat.fits(chunkBytes))) {
                                assert flat.isEmpty() || (constant == null && flat.count() == produced);
                                off = flat.reserve(chunkBytes);
                                bytes = flat.bytes();
                                plainDecoder.copyPlainPayloads(bytes, off, ends, fromPage);
                                haveFlatChunk = true;
                            }
                        }
                        if (haveFlatChunk) {
                            if (Utf8Sanitizer.isPackedWellFormed(bytes, off, chunkBytes, ends, fromPage) == false) {
                                long hint = Math.max(chunkBytes, fromPage * 3L);
                                array = startSlowBytesBatch(flat, constant, produced, hint, fromPage, maxRows, blockFactory);
                                constant = null;
                                appendSanitizedPacked(array, bytes, off, ends, fromPage);
                            } else if (flat.isEmpty() == false) {
                                flat.commit(ends, fromPage);
                            } else if (constant == null && packedAllEqual(bytes, off, ends, fromPage)) {
                                assert produced == 0;
                                constant = BytesRef.deepCopyOf(new BytesRef(bytes, off, ends[0]));
                            } else if (constant != null && packedEqualsConstant(bytes, off, ends, fromPage, constant)) {
                                // Still constant: the chunk was decoded into scratch and is dropped.
                            } else {
                                long runBytes = constant == null ? 0 : (long) produced * constant.length;
                                if (flat.fits(runBytes + chunkBytes)) {
                                    if (constant == null) {
                                        flat.commit(ends, fromPage);
                                    } else {
                                        flat.commitAfterConstantRun(constant, produced, ends, fromPage);
                                    }
                                } else {
                                    array = startSlowBytesBatch(flat, constant, produced, chunkBytes, fromPage, maxRows, blockFactory);
                                    BytesRefArrayUtils.appendPacked(array, bytes, off, chunkBytes, ends, fromPage);
                                }
                                constant = null;
                            }
                        } else {
                            if (array == null) {
                                array = startSlowBytesBatch(flat, constant, produced, chunkBytes, fromPage, maxRows, blockFactory);
                                constant = null;
                            }
                            byte[] packed = UninitializedArrays.newByteArray(chunkBytes);
                            int packedLen = plainDecoder.copyPlainPayloads(packed, 0, ends, fromPage);
                            if (Utf8Sanitizer.isPackedWellFormed(packed, 0, packedLen, ends, fromPage)) {
                                BytesRefArrayUtils.appendPacked(array, packed, 0, packedLen, ends, fromPage);
                            } else {
                                appendSanitizedPacked(array, packed, 0, ends, fromPage);
                            }
                        }
                    }
                    advancePosition(fromPage);
                    produced += fromPage;
                    remaining -= fromPage;
                } else if (isUuid == false && canBulkAppendDelta()) {
                    assert ipDecode == null;
                    deltaDecoder.requireRemaining(fromPage);
                    int deltaLeft = fromPage;
                    while (deltaLeft > 0) {
                        if (array == null) {
                            if (flat.fits(0) == false) {
                                long nextBytes = deltaDecoder.nextValueBytes();
                                array = startSlowBytesBatch(flat, constant, produced, nextBytes, 1, maxRows, blockFactory);
                                constant = null;
                                continue;
                            }
                            long cap = flat.isEmpty() ? flat.maxPayloadBytes() : flat.remainingPayloadBytes();
                            int subCount = deltaDecoder.maxFittingCount(deltaLeft, cap);
                            if (subCount == 0 && flat.isEmpty() == false) {
                                array = startSlowBytesBatch(flat, null, produced, deltaDecoder.nextValueBytes(), 1, maxRows, blockFactory);
                                continue;
                            }
                            if (subCount == 0) {
                                long singleBytes = deltaDecoder.nextValueBytes();
                                array = startSlowBytesBatch(flat, constant, produced, singleBytes, 1, maxRows, blockFactory);
                                constant = null;
                                appendDeltaChunkToArray(array, 1, singleBytes, blockFactory.breaker());
                                advancePosition(1);
                                produced += 1;
                                remaining -= 1;
                                deltaLeft -= 1;
                                continue;
                            }
                            int subBytes = (int) deltaDecoder.lastFittingBytes();
                            int[] ends = new int[subCount];
                            int off = flat.reserve(subBytes);
                            byte[] bytes = flat.bytes();
                            deltaDecoder.copyPayloads(bytes, off, ends, subCount);
                            if (Utf8Sanitizer.isPackedWellFormed(bytes, off, subBytes, ends, subCount) == false) {
                                long hint = Math.max(subBytes, subCount * 3L);
                                array = startSlowBytesBatch(flat, constant, produced, hint, subCount, maxRows, blockFactory);
                                constant = null;
                                appendSanitizedPacked(array, bytes, off, ends, subCount);
                            } else if (flat.isEmpty() == false) {
                                flat.commit(ends, subCount);
                            } else if (constant == null && packedAllEqual(bytes, off, ends, subCount)) {
                                assert produced == 0;
                                constant = BytesRef.deepCopyOf(new BytesRef(bytes, off, ends[0]));
                            } else if (constant != null && packedEqualsConstant(bytes, off, ends, subCount, constant)) {
                                // Still constant: scratch is dropped; deltaDecoder already copied prevBytes.
                            } else {
                                long runBytes = constant == null ? 0 : (long) produced * constant.length;
                                if (flat.fits(runBytes + subBytes)) {
                                    if (constant == null) {
                                        flat.commit(ends, subCount);
                                    } else {
                                        flat.commitAfterConstantRun(constant, produced, ends, subCount);
                                    }
                                } else {
                                    array = startSlowBytesBatch(flat, constant, produced, subBytes, subCount, maxRows, blockFactory);
                                    BytesRefArrayUtils.appendPacked(array, bytes, off, subBytes, ends, subCount);
                                }
                                constant = null;
                            }
                            advancePosition(subCount);
                            produced += subCount;
                            remaining -= subCount;
                            deltaLeft -= subCount;
                        } else {
                            long maxScratch = Math.min(DELTA_SLOW_CHUNK_BYTES, Math.max(1L, blockFactory.maxPrimitiveArrayBytes()));
                            int subCount = deltaDecoder.maxFittingCount(deltaLeft, maxScratch);
                            long subBytes;
                            if (subCount == 0) {
                                subCount = 1;
                                subBytes = deltaDecoder.nextValueBytes();
                            } else {
                                subBytes = deltaDecoder.lastFittingBytes();
                            }
                            appendDeltaChunkToArray(array, subCount, subBytes, blockFactory.breaker());
                            advancePosition(subCount);
                            produced += subCount;
                            remaining -= subCount;
                            deltaLeft -= subCount;
                        }
                    }
                } else {
                    BytesRef[] vals = readBinaryValues(fromPage);
                    materializeBinaries(vals, fromPage, isUuid, ipDecode);
                    if (array == null && flat.isEmpty() == false) {
                        array = startSlowBytesBatch(flat, null, produced, totalBytes(vals, fromPage), fromPage, maxRows, blockFactory);
                    }
                    if (array != null) {
                        appendAll(array, vals, fromPage);
                    } else if (fromPage > 0) {
                        if (constant == null) {
                            if (allEqualTo(vals, fromPage, vals[0])) {
                                constant = BytesRef.deepCopyOf(vals[0]);
                            } else {
                                array = new BytesRefArray(
                                    maxRows,
                                    blockFactory.bigArrays(),
                                    extrapolateByteHint(totalBytes(vals, fromPage), fromPage, maxRows)
                                );
                                appendAll(array, vals, fromPage);
                            }
                        } else if (allEqualTo(vals, fromPage, constant) == false) {
                            array = new BytesRefArray(
                                maxRows,
                                blockFactory.bigArrays(),
                                (long) produced * constant.length + totalBytes(vals, fromPage)
                            );
                            appendConstantCopies(array, constant, produced);
                            appendAll(array, vals, fromPage);
                            constant = null;
                        }
                    }
                    advancePosition(fromPage);
                    produced += fromPage;
                    remaining -= fromPage;
                }
            }
            if (array != null) {
                Block result = blockFactory.newBytesRefArrayVector(array, produced).asBlock();
                array = null;
                return result;
            }
            if (flat.isEmpty() == false) {
                assert constant == null && flat.count() == produced : flat.count() + " != " + produced;
                return flat.build(blockFactory).asBlock();
            }
            return blockFactory.newConstantBytesRefBlockWith(constant == null ? new BytesRef() : constant, produced);
        } catch (Throwable e) {
            ParquetReadFailures.closePreservingCause(e, array);
            throw e;
        }
    }

    /**
     * Moves a required batch to the slow {@link BytesRefArray} path: the values held so far, either {@code produced}
     * copies of {@code constant} or the committed values of {@code flat}, are appended one at a time. The batch
     * stays on the array until it ends. {@code nextChunkBytes} only sizes the array.
     */
    private static BytesRefArray startSlowBytesBatch(
        FlatBytesRefAccumulator flat,
        @Nullable BytesRef constant,
        int produced,
        long nextChunkBytes,
        int nextChunkValues,
        int maxRows,
        BlockFactory blockFactory
    ) {
        assert constant == null || flat.isEmpty() : "a constant batch holds no flat values";
        long seenBytes = constant == null ? flat.length() : (long) produced * constant.length;
        long hint = extrapolateByteHint(seenBytes + nextChunkBytes, produced + nextChunkValues, maxRows);
        BytesRefArray array = new BytesRefArray(maxRows, blockFactory.bigArrays(), hint);
        try {
            if (constant != null) {
                appendConstantCopies(array, constant, produced);
            } else {
                flat.appendTo(array);
            }
        } catch (Throwable e) {
            ParquetReadFailures.closePreservingCause(e, array);
            throw e;
        }
        return array;
    }

    /**
     * Reads a batch of an optional BINARY column. While every chunk so far is PLAIN or {@code DELTA_BYTE_ARRAY},
     * well-formed, and null-free, the values go to {@code flat} as in {@link #readRequiredBytesBatch} and the batch
     * becomes a {@code DirectBytesRefVector}. The first chunk that is not (UUID, IP, dictionary, fallback reader,
     * nulls, or malformed UTF-8), or that would grow {@code flat} past {@link BlockFactory#maxPrimitiveArrayBytes()},
     * moves the batch to a {@link BytesRefBlock.Builder} for good.
     * Unlike the required path there is no constant detection here, as before.
     */
    private Block readOptionalBytesBatch(
        int maxRows,
        BlockFactory blockFactory,
        boolean isUuid,
        @Nullable ParquetColumnDecoding.IpDecode ipDecode
    ) {
        FlatBytesRefAccumulator flat = new FlatBytesRefAccumulator(maxRows, blockFactory.maxPrimitiveArrayBytes());
        BytesRefBlock.Builder builder = null;
        int produced = 0;
        int remaining = maxRows;
        long firstPageBytes = -1L;
        try {
            while (remaining > 0 && ensurePage()) {
                int fromPage = Math.min(remaining, availableInPage());
                WordMask pageNulls = buffers.valueSelection(fromPage);
                int nonNull = defDecoder.readBatch(fromPage, pageNulls, 0);
                if (isUuid == false && canBulkAppendPlain()) {
                    assert ipDecode == null;
                    byte[] packed = null;
                    int[] ends = null;
                    int packedLen = 0;
                    boolean wellFormed = true;
                    boolean committedToFlat = false;
                    if (nonNull > 0) {
                        int chunkBytes = plainDecoder.plainPayloadBytes(nonNull);
                        ends = buffers.ends(nonNull);
                        assert ends.length >= nonNull;
                        // flat holds every value so far only while no null has been seen: then its count is produced.
                        boolean intoFlat = builder == null && nonNull == fromPage && flat.count() == produced && flat.fits(chunkBytes);
                        int packedOff = 0;
                        if (intoFlat) {
                            packedOff = flat.reserve(chunkBytes);
                            packed = flat.bytes();
                        } else {
                            packed = UninitializedArrays.newByteArray(chunkBytes);
                        }
                        packedLen = plainDecoder.copyPlainPayloads(packed, packedOff, ends, nonNull);
                        wellFormed = Utf8Sanitizer.isPackedWellFormed(packed, packedOff, packedLen, ends, nonNull);
                        if (firstPageBytes < 0) {
                            firstPageBytes = packedLen;
                        }
                        if (intoFlat && wellFormed) {
                            flat.commit(ends, nonNull);
                            committedToFlat = true;
                        } else if (intoFlat) {
                            // Rare: hand the malformed chunk to the builder path below, which reads it from offset 0.
                            packed = Arrays.copyOfRange(packed, packedOff, packedOff + packedLen);
                        }
                    }
                    if (committedToFlat) {
                        // Nothing else to do: the chunk's values are in flat.
                    } else if (builder == null && flat.isEmpty() == false) {
                        builder = startSlowOptionalBytesBatch(flat, produced, maxRows, blockFactory);
                        appendNullablePacked(builder, packed, packedLen, ends, wellFormed, pageNulls, fromPage, nonNull);
                    } else if (builder != null) {
                        appendNullablePacked(builder, packed, packedLen, ends, wellFormed, pageNulls, fromPage, nonNull);
                    } else if (nonNull > 0) {
                        builder = blockFactory.newBytesRefBlockBuilder(maxRows, extrapolateByteHint(firstPageBytes, fromPage, maxRows));
                        for (int i = 0; i < produced; i++) {
                            builder.appendNull();
                        }
                        appendNullablePacked(builder, packed, packedLen, ends, wellFormed, pageNulls, fromPage, nonNull);
                    }
                } else if (isUuid == false && canBulkAppendDelta()) {
                    assert ipDecode == null;
                    deltaDecoder.requireRemaining(nonNull);
                    boolean committedToFlat = false;
                    if (nonNull > 0) {
                        boolean canTryFlat = builder == null && nonNull == fromPage && flat.count() == produced && flat.fits(0);
                        if (canTryFlat && deltaDecoder.maxFittingCount(nonNull, flat.remainingPayloadBytes()) == nonNull) {
                            int chunkBytes = (int) deltaDecoder.lastFittingBytes();
                            assert flat.fits(chunkBytes);
                            int[] ends = new int[nonNull];
                            int packedOff = flat.reserve(chunkBytes);
                            byte[] packed = flat.bytes();
                            int packedLen = deltaDecoder.copyPayloads(packed, packedOff, ends, nonNull);
                            boolean wellFormed = Utf8Sanitizer.isPackedWellFormed(packed, packedOff, packedLen, ends, nonNull);
                            if (firstPageBytes < 0) {
                                firstPageBytes = packedLen;
                            }
                            if (wellFormed) {
                                flat.commit(ends, nonNull);
                            } else {
                                builder = startSlowOptionalBytesBatch(flat, produced, maxRows, blockFactory);
                                appendSanitizedPacked(builder, packed, packedOff, ends, nonNull);
                            }
                            committedToFlat = true;
                        }
                    }
                    if (committedToFlat == false) {
                        if (builder == null && flat.isEmpty() == false) {
                            builder = startSlowOptionalBytesBatch(flat, produced, maxRows, blockFactory);
                        }
                        if (builder == null && nonNull > 0) {
                            int sample = Math.min(nonNull, 64);
                            long hint = Math.min(DELTA_SLOW_CHUNK_BYTES, deltaDecoder.payloadBytes(sample));
                            builder = blockFactory.newBytesRefBlockBuilder(
                                maxRows,
                                extrapolateByteHint(hint, Math.min(fromPage, sample), maxRows)
                            );
                            for (int i = 0; i < produced; i++) {
                                builder.appendNull();
                            }
                        }
                        if (builder != null) {
                            long maxScratch = Math.min(DELTA_SLOW_CHUNK_BYTES, Math.max(1L, blockFactory.maxPrimitiveArrayBytes()));
                            appendNullableDelta(builder, pageNulls, fromPage, blockFactory.breaker(), maxScratch);
                        }
                    }
                } else {
                    BytesRef[] vals = nonNull > 0 ? readBinaryValues(nonNull) : null;
                    if (vals != null) {
                        materializeBinaries(vals, nonNull, isUuid, ipDecode);
                    }
                    if (firstPageBytes < 0 && nonNull > 0) {
                        firstPageBytes = totalBytes(vals, nonNull);
                    }
                    if (builder == null && flat.isEmpty() == false) {
                        builder = startSlowOptionalBytesBatch(flat, produced, maxRows, blockFactory);
                    }
                    if (builder != null) {
                        appendNullableBinaries(builder, vals, pageNulls, fromPage);
                    } else if (nonNull > 0) {
                        builder = blockFactory.newBytesRefBlockBuilder(maxRows, extrapolateByteHint(firstPageBytes, fromPage, maxRows));
                        for (int i = 0; i < produced; i++) {
                            builder.appendNull();
                        }
                        appendNullableBinaries(builder, vals, pageNulls, fromPage);
                    }
                }
                advancePosition(fromPage);
                produced += fromPage;
                remaining -= fromPage;
            }
            if (builder == null && flat.isEmpty() == false) {
                assert flat.count() == produced : flat.count() + " != " + produced;
                return flat.build(blockFactory).asBlock();
            }
            if (builder == null && produced > 0) {
                return blockFactory.newConstantNullBlock(produced);
            }
            if (builder != null) {
                Block result = builder.build();
                Releasables.closeExpectNoException(builder);
                builder = null;
                return result;
            }
            assert produced == 0;
            try (var empty = blockFactory.newBytesRefBlockBuilder(0)) {
                return empty.build();
            }
        } catch (Throwable e) {
            ParquetReadFailures.closePreservingCause(e, builder);
            throw e;
        }
    }

    /**
     * Moves an optional batch whose values so far are all in {@code flat} (no nulls yet) to a
     * {@link BytesRefBlock.Builder}, which takes every later chunk.
     */
    private static BytesRefBlock.Builder startSlowOptionalBytesBatch(
        FlatBytesRefAccumulator flat,
        int produced,
        int maxRows,
        BlockFactory blockFactory
    ) {
        assert flat.count() == produced : flat.count() + " != " + produced;
        BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(
            maxRows,
            extrapolateByteHint(flat.length(), flat.count(), maxRows)
        );
        try {
            flat.appendTo(builder);
        } catch (Throwable e) {
            ParquetReadFailures.closePreservingCause(e, builder);
            throw e;
        }
        return builder;
    }

    private void materializeBinaries(BytesRef[] vals, int count, boolean isUuid, @Nullable ParquetColumnDecoding.IpDecode ipDecode) {
        if (ipDecode != null) {
            for (int i = 0; i < count; i++) {
                vals[i] = ParquetColumnDecoding.encodeRawFlbaIpEntry(ipDecode, vals[i]);
            }
            return;
        }
        if (isUuid) {
            for (int i = 0; i < count; i++) {
                BytesRef raw = vals[i];
                vals[i] = new BytesRef(ParquetColumnDecoding.uuidText(raw.bytes, raw.offset, raw.length));
            }
            return;
        }
        for (int i = 0; i < count; i++) {
            vals[i] = Utf8Sanitizer.sanitize(vals[i]);
        }
    }

    private boolean canBulkAppendPlain() {
        return activeDecoder == ActiveDecoder.PLAIN
            && currentEncoding == Encoding.PLAIN
            && descriptor.getPrimitiveType().getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.BINARY;
    }

    private boolean canBulkAppendDelta() {
        return activeDecoder == ActiveDecoder.DELTA_BA
            && descriptor.getPrimitiveType().getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.BINARY;
    }

    private void appendDeltaChunkToArray(BytesRefArray array, int subCount, long subBytes, CircuitBreaker breaker) {
        if (subBytes == 0L) {
            deltaDecoder.skip(subCount);
            BytesRef empty = new BytesRef();
            for (int i = 0; i < subCount; i++) {
                array.append(empty);
            }
            return;
        }
        long reserved = subBytes + (long) subCount * Integer.BYTES;
        breaker.addEstimateBytesAndMaybeBreak(reserved, DELTA_SCRATCH_BREAKER_LABEL);
        try {
            int len = Math.toIntExact(subBytes);
            byte[] scratch = UninitializedArrays.newByteArray(len);
            int[] ends = new int[subCount];
            int decoded = deltaDecoder.copyPayloads(scratch, 0, ends, subCount);
            if (Utf8Sanitizer.isPackedWellFormed(scratch, 0, decoded, ends, subCount)) {
                BytesRefArrayUtils.appendPacked(array, scratch, 0, decoded, ends, subCount);
            } else {
                appendSanitizedPacked(array, scratch, 0, ends, subCount);
            }
        } finally {
            breaker.addWithoutBreaking(-reserved);
        }
    }

    private void appendDeltaChunkToBuilder(BytesRefBlock.Builder builder, int subCount, long subBytes, CircuitBreaker breaker) {
        if (subBytes == 0L) {
            deltaDecoder.skip(subCount);
            BytesRef empty = new BytesRef();
            for (int i = 0; i < subCount; i++) {
                builder.appendBytesRef(empty);
            }
            return;
        }
        long reserved = subBytes + (long) subCount * Integer.BYTES;
        breaker.addEstimateBytesAndMaybeBreak(reserved, DELTA_SCRATCH_BREAKER_LABEL);
        try {
            int len = Math.toIntExact(subBytes);
            byte[] scratch = UninitializedArrays.newByteArray(len);
            int[] ends = new int[subCount];
            int decoded = deltaDecoder.copyPayloads(scratch, 0, ends, subCount);
            boolean wellFormed = Utf8Sanitizer.isPackedWellFormed(scratch, 0, decoded, ends, subCount);
            BytesRef scratchRef = new BytesRef();
            scratchRef.bytes = scratch;
            int start = 0;
            for (int i = 0; i < subCount; i++) {
                int end = ends[i];
                scratchRef.offset = start;
                scratchRef.length = end - start;
                builder.appendBytesRef(wellFormed ? scratchRef : Utf8Sanitizer.sanitize(scratchRef));
                start = end;
            }
        } finally {
            breaker.addWithoutBreaking(-reserved);
        }
    }

    private void appendNullableDelta(
        BytesRefBlock.Builder builder,
        WordMask pageNulls,
        int fromPage,
        CircuitBreaker breaker,
        long maxScratch
    ) {
        int row = 0;
        while (row < fromPage) {
            if (pageNulls.get(row)) {
                builder.appendNull();
                row++;
                continue;
            }
            int runEnd = row + 1;
            while (runEnd < fromPage && pageNulls.get(runEnd) == false) {
                runEnd++;
            }
            int runLeft = runEnd - row;
            while (runLeft > 0) {
                int subCount = deltaDecoder.maxFittingCount(runLeft, maxScratch);
                long subBytes;
                if (subCount == 0) {
                    subCount = 1;
                    subBytes = deltaDecoder.nextValueBytes();
                } else {
                    subBytes = deltaDecoder.lastFittingBytes();
                }
                appendDeltaChunkToBuilder(builder, subCount, subBytes, breaker);
                row += subCount;
                runLeft -= subCount;
            }
        }
    }

    private static void appendSanitizedPacked(BytesRefBlock.Builder builder, byte[] packed, int packedOff, int[] exclusiveEnds, int count) {
        BytesRef scratch = new BytesRef();
        scratch.bytes = packed;
        int start = packedOff;
        for (int i = 0; i < count; i++) {
            int end = packedOff + exclusiveEnds[i];
            scratch.offset = start;
            scratch.length = end - start;
            builder.appendBytesRef(Utf8Sanitizer.sanitize(scratch));
            start = end;
        }
    }

    /** {@code exclusiveEnds} are relative to {@code packedOff} in all three packed helpers below. */
    private static boolean packedAllEqual(byte[] packed, int packedOff, int[] exclusiveEnds, int count) {
        if (count <= 1) {
            return true;
        }
        int firstLen = exclusiveEnds[0];
        for (int i = 1; i < count; i++) {
            int start = packedOff + exclusiveEnds[i - 1];
            int len = packedOff + exclusiveEnds[i] - start;
            if (len != firstLen) {
                return false;
            }
            if (firstLen > 0 && Arrays.equals(packed, packedOff, packedOff + firstLen, packed, start, start + len) == false) {
                return false;
            }
        }
        return true;
    }

    private static boolean packedEqualsConstant(byte[] packed, int packedOff, int[] exclusiveEnds, int count, BytesRef constant) {
        int start = packedOff;
        for (int i = 0; i < count; i++) {
            int end = packedOff + exclusiveEnds[i];
            int len = end - start;
            if (len != constant.length) {
                return false;
            }
            if (len > 0 && Arrays.equals(packed, start, end, constant.bytes, constant.offset, constant.offset + len) == false) {
                return false;
            }
            start = end;
        }
        return true;
    }

    private static void appendSanitizedPacked(BytesRefArray array, byte[] packed, int packedOff, int[] exclusiveEnds, int count) {
        BytesRef scratch = new BytesRef();
        int start = packedOff;
        for (int i = 0; i < count; i++) {
            int end = packedOff + exclusiveEnds[i];
            scratch.bytes = packed;
            scratch.offset = start;
            scratch.length = end - start;
            array.append(Utf8Sanitizer.sanitize(scratch));
            start = end;
        }
    }

    private static void appendConstantCopies(BytesRefArray array, BytesRef constant, int times) {
        for (int i = 0; i < times; i++) {
            array.append(constant);
        }
    }

    private static void appendAll(BytesRefArray array, BytesRef[] vals, int count) {
        for (int i = 0; i < count; i++) {
            array.append(vals[i]);
        }
    }

    private static long totalBytes(BytesRef[] vals, int count) {
        long n = 0;
        for (int i = 0; i < count; i++) {
            n += vals[i].length;
        }
        return n;
    }

    private static long extrapolateByteHint(long seenBytes, int seenPositions, int totalPositions) {
        if (seenPositions <= 0) {
            return seenBytes;
        }
        // Batch 2+ often starts on a leftover tail of 1-few values. Scaling that by maxRows
        // pre-sizes Bytes.pages[] to a huge empty pointer array that build() never shrinks.
        if (seenPositions < totalPositions && seenPositions < 32) {
            return seenBytes;
        }
        if (totalPositions > 0 && seenBytes > Long.MAX_VALUE / totalPositions) {
            return Long.MAX_VALUE;
        }
        return seenBytes * totalPositions / seenPositions;
    }

    private static boolean allEqualTo(BytesRef[] vals, int count, BytesRef expected) {
        for (int i = 0; i < count; i++) {
            if (expected.bytesEquals(vals[i]) == false) {
                return false;
            }
        }
        return true;
    }

    private static void appendAll(BytesRefBlock.Builder builder, BytesRef[] vals, int count) {
        for (int i = 0; i < count; i++) {
            builder.appendBytesRef(vals[i]);
        }
    }

    private static void appendNullablePacked(
        BytesRefBlock.Builder builder,
        byte[] packed,
        int packedLen,
        int[] exclusiveEnds,
        boolean wellFormed,
        WordMask pageNulls,
        int fromPage,
        int nonNull
    ) {
        if (nonNull == 0) {
            for (int i = 0; i < fromPage; i++) {
                builder.appendNull();
            }
            return;
        }
        BytesRef scratch = new BytesRef();
        scratch.bytes = packed;
        int valIdx = 0;
        int start = 0;
        for (int i = 0; i < fromPage; i++) {
            if (pageNulls.get(i)) {
                builder.appendNull();
            } else {
                int end = exclusiveEnds[valIdx];
                scratch.offset = start;
                scratch.length = end - start;
                builder.appendBytesRef(wellFormed ? scratch : Utf8Sanitizer.sanitize(scratch));
                start = end;
                valIdx++;
            }
        }
        assert valIdx == nonNull && start == packedLen;
    }

    private static void appendNullableBinaries(BytesRefBlock.Builder builder, BytesRef[] vals, WordMask pageNulls, int fromPage) {
        if (vals == null) {
            for (int i = 0; i < fromPage; i++) {
                builder.appendNull();
            }
            return;
        }
        int valIdx = 0;
        for (int i = 0; i < fromPage; i++) {
            if (pageNulls.get(i)) {
                builder.appendNull();
            } else {
                builder.appendBytesRef(vals[valIdx++]);
            }
        }
    }

    private BytesRef[] readBinaryValues(int count) {
        BytesRef[] values = new BytesRef[count];
        readBinariesDispatch(values, 0, count);
        return values;
    }

    private Block readBytesBatchAsOrdinals(int maxRows, BlockFactory blockFactory, @Nullable ParquetColumnDecoding.IpDecode ipDecode) {
        int[] ordinals = ValueArrays.ints(maxRows, maxDefLevel > 0);
        WordMask nulls = maxDefLevel > 0 ? buffers.nullsMask(maxRows) : null;
        int produced = 0;
        int remaining = maxRows;
        boolean fallback = false;
        while (remaining > 0 && ensurePage()) {
            if (currentEncoding.usesDictionary() == false) {
                fallback = true;
                break;
            }
            int fromPage = Math.min(remaining, availableInPage());
            if (nulls == null) {
                dictDecoder.readIndices(ordinals, produced, fromPage);
            } else {
                int nonNull = defDecoder.readBatch(fromPage, nulls, produced);
                if (nonNull == fromPage) {
                    dictDecoder.readIndices(ordinals, produced, fromPage);
                } else if (nonNull > 0) {
                    int[] packed = UninitializedArrays.newIntArray(nonNull);
                    dictDecoder.readIndices(packed, 0, nonNull);
                    int pi = 0;
                    for (int i = 0; i < fromPage; i++) {
                        if (nulls.get(produced + i) == false) {
                            ordinals[produced + i] = packed[pi++];
                        }
                    }
                }
            }
            advancePosition(fromPage);
            produced += fromPage;
            remaining -= fromPage;
        }
        if (fallback) {
            return finishMaterializedFallback(ordinals, nulls, produced, remaining, blockFactory, ipDecode);
        }
        return buildOrdinalResult(ordinals, nulls, produced, blockFactory, ipDecode);
    }

    private Block buildOrdinalResult(
        int[] ordinals,
        WordMask nulls,
        int produced,
        BlockFactory blockFactory,
        @Nullable ParquetColumnDecoding.IpDecode ipDecode
    ) {
        if (produced == 0) {
            return blockFactory.newConstantNullBlock(0);
        }
        if (nulls != null && nulls.popCount() == produced) {
            return blockFactory.newConstantNullBlock(produced);
        }
        BytesRef[] dict = transformedDict(ipDecode);
        // Non-null, all-equal indices: emit a constant block to skip the ordinal indirection.
        if (nulls == null || nulls.isEmpty()) {
            int constantOrdinal = detectConstantOrdinal(ordinals, produced);
            if (constantOrdinal >= 0) {
                return blockFactory.newConstantBytesRefBlockWith(dict[constantOrdinal], produced);
            }
        }
        IntBlock ordinalsBlock = null;
        BytesRefVector dictVector = null;
        try {
            ordinalsBlock = buildOrdinalsBlock(ordinals, nulls, produced, blockFactory);
            dictVector = buildDictionaryVector(dict, blockFactory);
            return new OrdinalBytesRefBlock(ordinalsBlock, dictVector);
        } catch (Throwable e) {
            ParquetReadFailures.closePreservingCause(e, ordinalsBlock, dictVector);
            throw e;
        }
    }

    private static int detectConstantOrdinal(int[] ordinals, int produced) {
        if (produced == 0) {
            return -1;
        }
        int first = ordinals[0];
        for (int i = 1; i < produced; i++) {
            if (ordinals[i] != first) {
                return -1;
            }
        }
        return first;
    }

    private IntBlock buildOrdinalsBlock(int[] ordinals, WordMask nulls, int produced, BlockFactory blockFactory) {
        int[] sized = produced < ordinals.length ? Arrays.copyOf(ordinals, produced) : ordinals;
        if (nulls == null || nulls.isEmpty()) {
            return blockFactory.newIntArrayVector(sized, produced).asBlock();
        }
        return blockFactory.newIntArrayBlock(sized, produced, null, nulls.toBitSet(), Block.MvOrdering.UNORDERED);
    }

    private BytesRefVector buildDictionaryVector(BytesRef[] entries, BlockFactory blockFactory) {
        BytesRefVector vector = ensureCachedDictVector(entries, blockFactory);
        vector.incRef();
        return vector;
    }

    private BytesRefVector ensureCachedDictVector(BytesRef[] entries, BlockFactory blockFactory) {
        // parent() is fixed for this reader's life: the iterator uses one factory, and
        // ParquetColumnExtractor.decodeFlat allocates one reader per call. A caller that
        // reused a reader across factories would fail the assert below.
        BlockFactory parent = blockFactory.parent();
        if (cachedDictVector != null && cachedDictVectorSource == dictionary) {
            assert cachedDictVector.blockFactory() == parent
                : "PageColumnReader cached dict vector factory [" + cachedDictVector.blockFactory() + "] != batch parent [" + parent + "]";
            return cachedDictVector;
        }
        // First call for this reader, or — and this should never happen given parquet-mr keeps
        // one Dictionary per chunk and a PageColumnReader reads exactly one chunk — the
        // Dictionary identity changed mid-reader. Assert in dev/test builds so a violated
        // invariant fails loudly; rebuild rather than reuse a stale cache in production.
        assert cachedDictVector == null : "PageColumnReader saw a Dictionary identity change mid-chunk; reader should have been replaced";
        releaseCachedDictVector();
        BytesRefArray array = new BytesRefArray(entries.length, parent.bigArrays());
        BytesRefVector vector = null;
        boolean success = false;
        try {
            for (BytesRef entry : entries) {
                // entries come from transformedDict(); already sanitized UTF-8 or 16-byte IP.
                array.append(entry);
            }
            vector = parent.newBytesRefArrayVector(array, entries.length);
            // Wrap owns the array: BytesRefArrayVector.closeInternal closes values. Null the local
            // so a later throw in this try cannot double-close it.
            array = null;
            vector.allowPassingToDifferentDriver();
            cachedDictVector = vector;
            cachedDictVectorSource = dictionary;
            success = true;
            return vector;
        } finally {
            if (success == false) {
                if (vector != null) {
                    vector.close();
                } else if (array != null) {
                    array.close();
                }
            }
        }
    }

    private void releaseCachedDictVector() {
        BytesRefVector toRelease = cachedDictVector;
        cachedDictVector = null;
        cachedDictVectorSource = null;
        if (toRelease != null) {
            toRelease.decRef();
        }
    }

    /**
     * Dictionary entries for KEYWORD (UTF-8 sanitized) or raw binary IP (16-byte network order),
     * transformed once per {@link Dictionary}. Constant blocks and mixed-encoding fallback
     * prefixes consume this view instead of re-transforming entries per row.
     */
    private BytesRef[] transformedDict(@Nullable ParquetColumnDecoding.IpDecode ipDecode) {
        if (cachedSanitizedDict != null && cachedSanitizedDictSource == dictionary) {
            return cachedSanitizedDict;
        }
        BytesRef[] raw = dictDecoder.getDictionaryBytesRefs(dictionary);
        BytesRef[] transformed = raw;
        for (int i = 0; i < raw.length; i++) {
            BytesRef entry = raw[i];
            BytesRef mapped = ipDecode != null
                ? ParquetColumnDecoding.encodeRawFlbaIpEntry(ipDecode, entry)
                : Utf8Sanitizer.sanitize(entry);
            if (mapped != entry) {
                if (transformed == raw) {
                    transformed = Arrays.copyOf(raw, raw.length);
                }
                transformed[i] = mapped;
            }
        }
        cachedSanitizedDict = transformed;
        cachedSanitizedDictSource = dictionary;
        return transformed;
    }

    @Override
    public void close() {
        clearCurrentPage();
        deltaDecoder.close();
        activeBreaker = null;
        lastIds = null;
        deltaIntDecoder.clearInput();
        Releasables.close(chunkDictionary);
        chunkDictionary = null;
        releaseCachedDictVector();
        cachedSanitizedDict = null;
        cachedSanitizedDictSource = null;
    }

    private Block finishMaterializedFallback(
        int[] ordinals,
        WordMask nulls,
        int produced,
        int remaining,
        BlockFactory blockFactory,
        @Nullable ParquetColumnDecoding.IpDecode ipDecode
    ) {
        int total = produced + remaining;
        WordMask combinedNulls = nulls;
        BytesRefBlock.Builder builder = null;
        try {
            boolean prefixHasValue = false;
            if (produced > 0) {
                if (combinedNulls == null) {
                    prefixHasValue = true;
                } else {
                    for (int i = 0; i < produced; i++) {
                        if (combinedNulls.get(i) == false) {
                            prefixHasValue = true;
                            break;
                        }
                    }
                }
            }
            if (prefixHasValue) {
                BytesRef[] dict = transformedDict(ipDecode);
                builder = blockFactory.newBytesRefBlockBuilder(total, dictPrefixBytes(dict, ordinals, combinedNulls, produced));
                appendDictPrefix(builder, dict, ordinals, combinedNulls, produced);
            }
            int filled = produced;
            while (remaining > 0 && ensurePage()) {
                int fromPage = Math.min(remaining, availableInPage());
                if (combinedNulls == null) {
                    if (ipDecode == null && canBulkAppendDelta()) {
                        deltaDecoder.requireRemaining(fromPage);
                        long maxScratch = Math.min(DELTA_SLOW_CHUNK_BYTES, Math.max(1L, blockFactory.maxPrimitiveArrayBytes()));
                        if (builder == null) {
                            int sample = Math.min(fromPage, 64);
                            long hint = Math.min(DELTA_SLOW_CHUNK_BYTES, deltaDecoder.payloadBytes(sample));
                            builder = blockFactory.newBytesRefBlockBuilder(total, extrapolateByteHint(hint, sample, total));
                        }
                        int deltaLeft = fromPage;
                        while (deltaLeft > 0) {
                            int subCount = deltaDecoder.maxFittingCount(deltaLeft, maxScratch);
                            long subBytes;
                            if (subCount == 0) {
                                subCount = 1;
                                subBytes = deltaDecoder.nextValueBytes();
                            } else {
                                subBytes = deltaDecoder.lastFittingBytes();
                            }
                            appendDeltaChunkToBuilder(builder, subCount, subBytes, blockFactory.breaker());
                            deltaLeft -= subCount;
                        }
                    } else {
                        BytesRef[] vals = readBinaryValues(fromPage);
                        materializeBinaries(vals, fromPage, false, ipDecode);
                        if (builder == null) {
                            builder = blockFactory.newBytesRefBlockBuilder(total, totalBytes(vals, fromPage));
                        }
                        appendAll(builder, vals, fromPage);
                    }
                } else {
                    WordMask pageNulls = buffers.valueSelection(fromPage);
                    int nonNull = defDecoder.readBatch(fromPage, pageNulls, 0);
                    for (int i = 0; i < fromPage; i++) {
                        if (pageNulls.get(i)) {
                            combinedNulls.set(filled + i);
                        }
                    }
                    if (ipDecode == null && canBulkAppendDelta()) {
                        deltaDecoder.requireRemaining(nonNull);
                        if (builder == null && nonNull > 0) {
                            int sample = Math.min(nonNull, 64);
                            long hint = Math.min(DELTA_SLOW_CHUNK_BYTES, deltaDecoder.payloadBytes(sample));
                            builder = blockFactory.newBytesRefBlockBuilder(
                                total,
                                extrapolateByteHint(hint, Math.min(fromPage, sample), total)
                            );
                            for (int i = 0; i < filled; i++) {
                                builder.appendNull();
                            }
                        }
                        if (builder != null) {
                            long maxScratch = Math.min(DELTA_SLOW_CHUNK_BYTES, Math.max(1L, blockFactory.maxPrimitiveArrayBytes()));
                            appendNullableDelta(builder, pageNulls, fromPage, blockFactory.breaker(), maxScratch);
                        }
                    } else {
                        BytesRef[] vals = nonNull > 0 ? readBinaryValues(nonNull) : null;
                        if (vals != null) {
                            materializeBinaries(vals, nonNull, false, ipDecode);
                        }
                        if (builder == null) {
                            if (nonNull > 0) {
                                builder = blockFactory.newBytesRefBlockBuilder(total, totalBytes(vals, nonNull));
                                for (int i = 0; i < filled; i++) {
                                    builder.appendNull();
                                }
                                appendNullableBinaries(builder, vals, pageNulls, fromPage);
                            }
                        } else {
                            appendNullableBinaries(builder, vals, pageNulls, fromPage);
                        }
                    }
                }
                advancePosition(fromPage);
                filled += fromPage;
                remaining -= fromPage;
            }
            if (combinedNulls != null && combinedNulls.isEmpty() == false) {
                Block allNull = ConstantBlockDetection.tryAllNull(combinedNulls.toBitSet(), filled, blockFactory);
                if (allNull != null) {
                    Releasables.closeExpectNoException(builder);
                    builder = null;
                    return allNull;
                }
            }
            if (builder != null) {
                Block result = builder.build();
                Releasables.closeExpectNoException(builder);
                builder = null;
                return result;
            }
            assert filled == 0;
            try (var empty = blockFactory.newBytesRefBlockBuilder(0)) {
                return empty.build();
            }
        } catch (Throwable e) {
            ParquetReadFailures.closePreservingCause(e, builder);
            throw e;
        }
    }

    private static long dictPrefixBytes(BytesRef[] dict, int[] ordinals, WordMask nulls, int produced) {
        long n = 0;
        for (int i = 0; i < produced; i++) {
            if (nulls == null || nulls.get(i) == false) {
                n += dict[ordinals[i]].length;
            }
        }
        return n;
    }

    private static void appendDictPrefix(BytesRefBlock.Builder builder, BytesRef[] dict, int[] ordinals, WordMask nulls, int produced) {
        for (int i = 0; i < produced; i++) {
            if (nulls != null && nulls.get(i)) {
                builder.appendNull();
            } else {
                builder.appendBytesRef(dict[ordinals[i]]);
            }
        }
    }

    // --- Datetime ---

    private Block readDatetimeBatch(int maxRows, BlockFactory blockFactory, @Nullable int[] sourcePositions, int sourceOffset) {
        ParquetColumnDecoding.DatetimeDecode decode = ParquetColumnDecoding.datetimeDecodeFor(info);
        if (decode == ParquetColumnDecoding.DatetimeDecode.INT96) {
            return readInt96Batch(maxRows, blockFactory);
        }
        if (decode == ParquetColumnDecoding.DatetimeDecode.STRING_PARSE) {
            // Declared string->datetime coercion: decode the column natively as bytes (dictionary and plain paths
            // both reused as-is), then parse each value with the column's declared format (ISO default) via the
            // shared scalar. An unparseable value follows the read's error policy through onCoercionFailure:
            // a live sink nulls the position + warns, a null sink (fail_fast) fails the read.
            Block bytes = readBytesBatch(maxRows, blockFactory, null);
            try {
                return datetimeBlockWithDeferredStrict(bytes, blockFactory, sourcePositions, sourceOffset);
            } finally {
                bytes.close();
            }
        }
        long[] values = ValueArrays.longs(maxRows, maxDefLevel > 0);
        if (maxDefLevel == 0) {
            int produced = 0;
            int remaining = maxRows;
            while (remaining > 0 && ensurePage()) {
                int fromPage = Math.min(remaining, availableInPage());
                readDatetimeValues(values, produced, fromPage, decode);
                advancePosition(fromPage);
                produced += fromPage;
                remaining -= fromPage;
            }
            Block constant = ConstantBlockDetection.tryConstantLong(values, produced, blockFactory);
            if (constant != null) return constant;
            if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
            return blockFactory.newLongArrayVector(values, produced).asBlock();
        }
        WordMask nulls = buffers.nullsMask(maxRows);
        int produced = 0;
        int remaining = maxRows;
        while (remaining > 0 && ensurePage()) {
            int fromPage = Math.min(remaining, availableInPage());
            int nonNull = defDecoder.readBatch(fromPage, nulls, produced);
            if (nonNull > 0) {
                if (nonNull == fromPage) {
                    readDatetimeValues(values, produced, nonNull, decode);
                } else {
                    long[] packed = UninitializedArrays.newLongArray(nonNull);
                    readDatetimeValues(packed, 0, nonNull, decode);
                    scatter(packed, values, nulls, produced, fromPage);
                }
            }
            advancePosition(fromPage);
            produced += fromPage;
            remaining -= fromPage;
        }
        if (nulls.isEmpty()) {
            Block constant = ConstantBlockDetection.tryConstantLong(values, produced, blockFactory);
            if (constant != null) return constant;
            if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
            return blockFactory.newLongArrayVector(values, produced).asBlock();
        }
        Block allNull = ConstantBlockDetection.tryAllNull(nulls.toBitSet(), produced, blockFactory);
        if (allNull != null) {
            return allNull;
        }
        if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
        return blockFactory.newLongArrayBlock(values, produced, null, nulls.toBitSet(), Block.MvOrdering.UNORDERED);
    }

    private void readDatetimeValues(long[] values, int offset, int count, ParquetColumnDecoding.DatetimeDecode decode) {
        LogicalTypeAnnotation logicalType = info.logicalType();
        // Switched rather than tested so a new DatetimeDecode constant breaks this engine's compilation too. Keying
        // it on "anything that is not INT64" would read a new 64-bit case with the 32-bit accessor and say nothing.
        switch (decode) {
            case INT64_EPOCH_MILLIS -> {
                readLongsDispatch(values, offset, count);
                // TIME reaches this arm too, `date` over a sub-millisecond column being a fused pair. Hoisted so an
                // unannotated INT64 skips the test instead of paying it per value.
                if (logicalType instanceof LogicalTypeAnnotation.TimestampLogicalTypeAnnotation
                    || logicalType instanceof LogicalTypeAnnotation.TimeLogicalTypeAnnotation) {
                    for (int i = 0; i < count; i++) {
                        values[offset + i] = ParquetColumnDecoding.convertTemporalToMillis(values[offset + i], logicalType);
                    }
                }
            }
            case DATE_DAYS, INT32_EPOCH_MILLIS -> {
                int[] intValues = buffers.ints(count);
                readIntsDispatch(intValues, 0, count);
                boolean dateDays = decode == ParquetColumnDecoding.DatetimeDecode.DATE_DAYS;
                for (int i = 0; i < count; i++) {
                    values[offset + i] = dateDays
                        ? ParquetColumnDecoding.dateDaysToMillis(intValues[i])
                        : ParquetColumnDecoding.int32AsInferredLong(intValues[i], logicalType);
                }
            }
            case INT96, STRING_PARSE -> throw new AssertionError("handled before the loop: " + decode);
        }
    }

    /**
     * Optimized-path counterpart of {@link ParquetFormatReader}'s {@code readDateNanosColumn}: decodes an INT64
     * {@code TIMESTAMP(MICROS|NANOS)} column -- or a {@code TIME(MICROS|NANOS)}, whose value is a nanosecond of day --
     * into a {@code DATE_NANOS} block. {@code NANOS}
     * passes through; {@code MICROS} is scaled ×1_000. {@code MICROS} values whose scaled instant falls outside the
     * representable {@code date_nanos} range (~1677-2262) are emitted as null (with one deduplicated warning) rather
     * than silently wrapping. The common in-range case keeps the existing no-null fast vector path; a null mask is
     * only materialised when a value actually overflows.
     */
    private Block readDateNanosBatch(int maxRows, BlockFactory blockFactory) {
        boolean micros = ParquetColumnDecoding.isMicrosTemporal(info.logicalType());
        long[] values = ValueArrays.longs(maxRows, maxDefLevel > 0);
        if (maxDefLevel == 0) {
            int produced = 0;
            int remaining = maxRows;
            while (remaining > 0 && ensurePage()) {
                int fromPage = Math.min(remaining, availableInPage());
                readLongsDispatch(values, produced, fromPage);
                advancePosition(fromPage);
                produced += fromPage;
                remaining -= fromPage;
            }
            WordMask overflow = scaleDateNanosDense(values, produced, micros);
            if (overflow == null) {
                Block constant = ConstantBlockDetection.tryConstantLong(values, produced, blockFactory);
                if (constant != null) return constant;
                if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
                return blockFactory.newLongArrayVector(values, produced).asBlock();
            }
            ParquetColumnDecoding.warnTimestampOutOfRange(name, informationalWarningSink);
            Block allNull = ConstantBlockDetection.tryAllNull(overflow.toBitSet(), produced, blockFactory);
            if (allNull != null) {
                return allNull;
            }
            if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
            return blockFactory.newLongArrayBlock(values, produced, null, overflow.toBitSet(), Block.MvOrdering.UNORDERED);
        }
        WordMask nulls = buffers.nullsMask(maxRows);
        int produced = 0;
        int remaining = maxRows;
        while (remaining > 0 && ensurePage()) {
            int fromPage = Math.min(remaining, availableInPage());
            int nonNull = defDecoder.readBatch(fromPage, nulls, produced);
            if (nonNull > 0) {
                if (nonNull == fromPage) {
                    readLongsDispatch(values, produced, nonNull);
                } else {
                    long[] packed = UninitializedArrays.newLongArray(nonNull);
                    readLongsDispatch(packed, 0, nonNull);
                    scatter(packed, values, nulls, produced, fromPage);
                }
            }
            advancePosition(fromPage);
            produced += fromPage;
            remaining -= fromPage;
        }
        boolean anyOverflow = scaleDateNanosMasked(values, produced, micros, nulls);
        if (anyOverflow) {
            ParquetColumnDecoding.warnTimestampOutOfRange(name, informationalWarningSink);
        }
        if (nulls.isEmpty()) {
            Block constant = ConstantBlockDetection.tryConstantLong(values, produced, blockFactory);
            if (constant != null) return constant;
            if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
            return blockFactory.newLongArrayVector(values, produced).asBlock();
        }
        Block allNull = ConstantBlockDetection.tryAllNull(nulls.toBitSet(), produced, blockFactory);
        if (allNull != null) {
            return allNull;
        }
        if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
        return blockFactory.newLongArrayBlock(values, produced, null, nulls.toBitSet(), Block.MvOrdering.UNORDERED);
    }

    /**
     * Scales a dense (no definition-level nulls) {@code MICROS} array -- a {@code TIMESTAMP} or a {@code TIME} -- to
     * nanoseconds in place, the same x1_000 {@code ParquetColumnDecoding.convertTemporalToNanos} applies on the
     * row-at-a-time path. A {@code NANOS} column is already in its final unit and is left untouched. Returns a mask of positions that
     * overflowed the representable {@code date_nanos} range (for the caller to null out), or {@code null} when
     * nothing overflowed (the common case, which keeps the no-null fast path).
     */
    private WordMask scaleDateNanosDense(long[] values, int count, boolean micros) {
        if (micros == false) {
            return null;
        }
        WordMask overflow = null;
        for (int i = 0; i < count; i++) {
            long raw = values[i];
            if (ParquetColumnDecoding.microsOverflowsNanos(raw)) {
                if (overflow == null) {
                    overflow = buffers.nullsMask(count);
                }
                overflow.set(i);
            } else {
                values[i] = raw * ParquetColumnDecoding.NANOS_PER_MICRO;
            }
        }
        return overflow;
    }

    /**
     * Scales the non-null {@code MICROS} positions ({@code TIMESTAMP} or {@code TIME}) to nanoseconds in place, extending {@code nulls}
     * with any positions that overflow the representable {@code date_nanos} range. A {@code NANOS} column needs no
     * scaling. Returns whether any overflow occurred.
     */
    private static boolean scaleDateNanosMasked(long[] values, int count, boolean micros, WordMask nulls) {
        if (micros == false) {
            return false;
        }
        boolean anyOverflow = false;
        for (int i = 0; i < count; i++) {
            if (nulls.get(i)) {
                continue;
            }
            long raw = values[i];
            if (ParquetColumnDecoding.microsOverflowsNanos(raw)) {
                nulls.set(i);
                anyOverflow = true;
            } else {
                values[i] = raw * ParquetColumnDecoding.NANOS_PER_MICRO;
            }
        }
        return anyOverflow;
    }

    private Block readInt96Batch(int maxRows, BlockFactory blockFactory) {
        long[] values = ValueArrays.longs(maxRows, maxDefLevel > 0);
        if (maxDefLevel == 0) {
            int produced = 0;
            int remaining = maxRows;
            while (remaining > 0 && ensurePage()) {
                int fromPage = Math.min(remaining, availableInPage());
                readInt96Values(values, produced, fromPage);
                advancePosition(fromPage);
                produced += fromPage;
                remaining -= fromPage;
            }
            Block constant = ConstantBlockDetection.tryConstantLong(values, produced, blockFactory);
            if (constant != null) return constant;
            if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
            return blockFactory.newLongArrayVector(values, produced).asBlock();
        }
        WordMask nulls = buffers.nullsMask(maxRows);
        int produced = 0;
        int remaining = maxRows;
        while (remaining > 0 && ensurePage()) {
            int fromPage = Math.min(remaining, availableInPage());
            int nonNull = defDecoder.readBatch(fromPage, nulls, produced);
            if (nonNull > 0) {
                if (nonNull == fromPage) {
                    readInt96Values(values, produced, nonNull);
                } else {
                    long[] packed = UninitializedArrays.newLongArray(nonNull);
                    readInt96Values(packed, 0, nonNull);
                    scatter(packed, values, nulls, produced, fromPage);
                }
            }
            advancePosition(fromPage);
            produced += fromPage;
            remaining -= fromPage;
        }
        if (nulls.isEmpty()) {
            Block constant = ConstantBlockDetection.tryConstantLong(values, produced, blockFactory);
            if (constant != null) return constant;
            if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
            return blockFactory.newLongArrayVector(values, produced).asBlock();
        }
        Block allNull = ConstantBlockDetection.tryAllNull(nulls.toBitSet(), produced, blockFactory);
        if (allNull != null) {
            return allNull;
        }
        if (needsShrinking(produced, maxRows)) values = Arrays.copyOf(values, produced);
        return blockFactory.newLongArrayBlock(values, produced, null, nulls.toBitSet(), Block.MvOrdering.UNORDERED);
    }

    private void readInt96Values(long[] values, int offset, int count) {
        BytesRef[] binaries = new BytesRef[count];
        switch (activeDecoder) {
            case DICT -> dictDecoder.readBinaries(binaries, 0, count, dictionary);
            case PLAIN -> plainDecoder.readFixedBinaries(binaries, 0, count, 12);
            case FALLBACK -> {
                for (int i = 0; i < count; i++) {
                    org.apache.parquet.io.api.Binary bin = fallbackReader.readBytes();
                    byte[] bytes = bin.getBytes();
                    binaries[i] = new BytesRef(bytes, 0, bytes.length);
                }
            }
            case DELTA_BA -> throw new AssertionError("DELTA_BA decoder cannot be active for INT96 column " + name);
            case DELTA_BP -> throw new AssertionError("DELTA_BP decoder cannot be active for INT96 column " + name);
        }
        for (int i = 0; i < count; i++) {
            values[offset + i] = ParquetColumnDecoding.int96ToEpochMillis(binaries[i].bytes, binaries[i].offset, binaries[i].length);
        }
    }

    private static boolean needsShrinking(int produced, int maxRows) {
        // Heuristic: resize if we save at least half the size
        return produced < maxRows / 2;
    }

    // --- Block construction helpers ---
    // Primitive batch methods decode directly into a fresh array that becomes the Block's
    // backing store. For full batches (produced == maxRows) this is zero-copy; partial
    // last batches are right-sized via Arrays.copyOf. DecodeBuffers scratch arrays are
    // used only as intermediaries that are consumed within a single batch (e.g. int-to-long
    // widening in readInt32AsLongBatch) and never handed to BlockFactory.

    // --- Scatter utilities ---

    private static void scatter(boolean[] packed, boolean[] output, WordMask nulls, int offset, int totalRows) {
        int pi = 0;
        for (int i = 0; i < totalRows; i++) {
            if (nulls.get(offset + i) == false) {
                output[offset + i] = packed[pi++];
            }
        }
    }

    private static void scatter(int[] packed, int[] output, WordMask nulls, int offset, int totalRows) {
        int pi = 0;
        for (int i = 0; i < totalRows; i++) {
            if (nulls.get(offset + i) == false) {
                output[offset + i] = packed[pi++];
            }
        }
    }

    private static void scatter(long[] packed, long[] output, WordMask nulls, int offset, int totalRows) {
        int pi = 0;
        for (int i = 0; i < totalRows; i++) {
            if (nulls.get(offset + i) == false) {
                output[offset + i] = packed[pi++];
            }
        }
    }

    private static void scatter(double[] packed, double[] output, WordMask nulls, int offset, int totalRows) {
        int pi = 0;
        for (int i = 0; i < totalRows; i++) {
            if (nulls.get(offset + i) == false) {
                output[offset + i] = packed[pi++];
            }
        }
    }
}
