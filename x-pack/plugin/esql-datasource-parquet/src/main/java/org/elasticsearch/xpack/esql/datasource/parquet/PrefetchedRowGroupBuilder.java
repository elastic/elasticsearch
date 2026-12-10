/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV1;
import org.apache.parquet.column.page.DataPageV2;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.compression.CompressionCodecFactory;
import org.apache.parquet.compression.CompressionCodecFactory.BytesInputDecompressor;
import org.apache.parquet.format.DataPageHeader;
import org.apache.parquet.format.DataPageHeaderV2;
import org.apache.parquet.format.DictionaryPageHeader;
import org.apache.parquet.format.InvalidParquetMetadataException;
import org.apache.parquet.format.PageHeader;
import org.apache.parquet.format.PageType;
import org.apache.parquet.format.Util;
import org.apache.parquet.format.converter.ParquetMetadataConverter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Set;

/**
 * Builds a {@link PrefetchedPageReadStore} from prefetched column chunk bytes for a single Parquet
 * row group. Replaces parquet-mr's {@code internalReadFilteredRowGroup} on the optimized iterator's
 * read path: bytes for skipped pages are never read, so filtered prefetch actually saves I/O
 * end-to-end.
 *
 * <p>For each projected column:
 * <ul>
 *   <li><b>Filtered path</b> (rowRanges + offset index present): walk the offset index and pick
 *       the pages whose row span overlaps the selection; slice each page's bytes from the
 *       prefetched chunks and parse the page header from the slice prefix.</li>
 *   <li><b>Sequential path</b> (no offset index or no row ranges):
 *       walk the column chunk linearly via {@link Util#readPageHeader(InputStream)} until
 *       {@code totalSize} bytes are consumed.</li>
 * </ul>
 *
 * <p>Encrypted columns and compression codecs this reader does not implement (Brotli, LZO)
 * surface as {@link IllegalArgumentException} (HTTP 400) so user-supplied files produce a
 * clear client-side error rather than a 500. Pages with CRC verification enabled are also
 * unsupported; the optimized iterator never enables CRC, so a request to handle one is
 * treated as a programmer error.
 */
final class PrefetchedRowGroupBuilder {

    private static final ParquetMetadataConverter METADATA_CONVERTER = new ParquetMetadataConverter();

    private PrefetchedRowGroupBuilder() {}

    /**
     * Builds an in-memory {@link PrefetchedPageReadStore} for the row group.
     *
     * @param block metadata for the row group
     * @param rowGroupOrdinal ordinal of the row group within the file (used in error messages
     *            and for offset-index lookup against {@code preloadedMetadata})
     * @param projectedSchema schema describing the projected columns; used to resolve
     *            {@link ColumnDescriptor}s that are stable across the iterator's lifetime
     * @param projectedColumnPaths dotted paths of the columns to materialize; columns outside
     *            this set are skipped
     * @param rowRanges optional surviving row ranges produced by
     *            {@link ColumnIndexRowRangesComputer}; when {@code null} the entire row group
     *            is loaded
     * @param preloadedMetadata source of {@link OffsetIndex} entries for filtered-path columns
     * @param prefetchedChunks non-null coalesced byte ranges produced by
     *            {@link ColumnChunkPrefetcher}, keyed by file offset
     * @param codecFactory shared {@link PlainCompressionCodecFactory} used to build per-column
     *            decompressors
     * @param breaker request breaker used by {@link PrefetchedPageReader} to charge heap
     *            decompression output for the current data page and cached dictionary
     */
    static PrefetchedPageReadStore build(
        BlockMetaData block,
        int rowGroupOrdinal,
        MessageType projectedSchema,
        Set<String> projectedColumnPaths,
        RowRanges rowRanges,
        PreloadedRowGroupMetadata preloadedMetadata,
        NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> prefetchedChunks,
        CompressionCodecFactory codecFactory,
        CircuitBreaker breaker
    ) {
        return build(
            block,
            rowGroupOrdinal,
            projectedSchema,
            projectedColumnPaths,
            rowRanges,
            preloadedMetadata,
            prefetchedChunks,
            codecFactory,
            breaker,
            ParquetDecodeBudget.NOOP
        );
    }

    static PrefetchedPageReadStore build(
        BlockMetaData block,
        int rowGroupOrdinal,
        MessageType projectedSchema,
        Set<String> projectedColumnPaths,
        RowRanges rowRanges,
        PreloadedRowGroupMetadata preloadedMetadata,
        NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> prefetchedChunks,
        CompressionCodecFactory codecFactory,
        CircuitBreaker breaker,
        ParquetDecodeBudget decodeBudget
    ) {
        if (prefetchedChunks == null) {
            throw new IllegalArgumentException("prefetchedChunks must not be null");
        }
        Map<String, ColumnDescriptor> descriptorsByPath = new HashMap<>();
        for (ColumnDescriptor desc : projectedSchema.getColumns()) {
            descriptorsByPath.put(String.join(".", desc.getPath()), desc);
        }

        Map<ColumnDescriptor, PrefetchedPageReader> readers = new HashMap<>();
        boolean success = false;
        try {
            for (ColumnChunkMetaData column : block.getColumns()) {
                String path = column.getPath().toDotString();
                if (projectedColumnPaths.contains(path) == false) {
                    continue;
                }
                if (column.isEncrypted()) {
                    // User-facing error: the file uses a feature we don't support. Use a plain
                    // IllegalArgumentException so it maps to HTTP 400 rather than 500 (a
                    // QlIllegalArgumentException would be wrong here per its Javadoc — that one is
                    // reserved for bugs and is mapped to 500).
                    throw new IllegalArgumentException(
                        "Encrypted columns are not supported by the optimized Parquet reader: column ["
                            + path
                            + "] in row group ["
                            + rowGroupOrdinal
                            + "]"
                    );
                }
                ColumnDescriptor descriptor = descriptorsByPath.get(path);
                if (descriptor == null) {
                    continue;
                }
                BytesInputDecompressor decompressor;
                try {
                    decompressor = codecFactory.getDecompressor(column.getCodec());
                } catch (UnsupportedOperationException e) {
                    // parquet-mr's CompressionCodecFactory contract for an unimplemented codec.
                    // Raise IAE so ExternalFailures.classify maps this to HTTP 400, matching the
                    // encrypted-column refusal above. The UOE is chained for the node log; classify
                    // does not forward IAE causes.
                    throw new IllegalArgumentException(
                        PlainCompressionCodecFactory.unsupportedDecompressionDetail(path, column.getCodec(), rowGroupOrdinal),
                        e
                    );
                }
                OffsetIndex offsetIndex = preloadedMetadata != null ? preloadedMetadata.getOffsetIndex(rowGroupOrdinal, path) : null;

                PrefetchedSource source = new PrefetchedSource(prefetchedChunks, rowGroupOrdinal);
                PrimitiveType primitiveType = descriptor.getPrimitiveType();
                PrefetchedPageReader reader;
                if (rowRanges != null && offsetIndex != null) {
                    reader = buildFiltered(
                        column,
                        primitiveType,
                        offsetIndex,
                        rowRanges,
                        source,
                        block.getRowCount(),
                        decompressor,
                        breaker,
                        rowGroupOrdinal,
                        decodeBudget
                    );
                } else {
                    reader = buildSequential(
                        column,
                        primitiveType,
                        source,
                        decompressor,
                        breaker,
                        rowGroupOrdinal,
                        decodeBudget,
                        rowRanges,
                        descriptor.getMaxRepetitionLevel() == 0
                    );
                }
                try {
                    PrefetchedPageReader previous = readers.putIfAbsent(descriptor, reader);
                    if (previous != null) {
                        throw new IllegalArgumentException("Duplicate column [" + path + "] in row group [" + rowGroupOrdinal + "]");
                    }
                } catch (Throwable t) {
                    try {
                        reader.close();
                    } catch (Throwable closeFailure) {
                        t.addSuppressed(closeFailure);
                    }
                    throw t;
                }
            }
            PrefetchedPageReadStore store = new PrefetchedPageReadStore(readers, block.getRowCount(), rowRanges);
            success = true;
            return store;
        } finally {
            // If we threw mid-build, release any per-column readers we already constructed.
            // Once the store is handed back, ownership transfers and its close() does the work.
            if (success == false) {
                Releasables.close(readers.values());
            }
        }
    }

    /**
     * Filtered path: pick pages whose row span overlaps {@code rowRanges} and slice each page's
     * bytes directly out of the prefetched chunks.
     *
     * <p>For repeated columns (maxRepLevel > 0), this assumes pages are row-aligned per
     * the OffsetIndex - i.e. firstRowIndex(p) is the first row whose values start in
     * page p. parquet-mr's writers always break pages on row boundaries, and
     * parquet-mr's own internalReadFilteredRowGroup makes the same assumption. Files
     * written by non-conformant writers may put a row's values across a page boundary;
     * our overlap-based page selection still drops extra non-matching rows via the
     * RECHECK filter applied upstream (see ColumnIndexRowRangesComputer doc), so
     * correctness is preserved but we may keep an extra page that contains no
     * matching rows. If a real-world non-conformant writer ever shows up: either
     * prefetch+include the previous/next page, or fall back to full-chunk fetch for
     * that column.
     */
    private static PrefetchedPageReader buildFiltered(
        ColumnChunkMetaData column,
        PrimitiveType primitiveType,
        OffsetIndex offsetIndex,
        RowRanges rowRanges,
        PrefetchedSource source,
        long rowGroupRowCount,
        BytesInputDecompressor decompressor,
        CircuitBreaker breaker,
        int rowGroupOrdinal,
        ParquetDecodeBudget decodeBudget
    ) {
        DictionaryPage dictPage = readDictionaryPageIfPresent(column, source, rowGroupOrdinal, offsetIndex);
        long valueCount = 0;
        List<PrefetchedPageReader.CompressedPage> pages = new ArrayList<>();
        int pageCount = offsetIndex.getPageCount();
        for (int p = 0; p < pageCount; p++) {
            long pageStartRow = offsetIndex.getFirstRowIndex(p);
            long pageEndRow = (p + 1 < pageCount) ? offsetIndex.getFirstRowIndex(p + 1) : rowGroupRowCount;
            if (rowRanges.overlaps(pageStartRow, pageEndRow) == false) {
                continue;
            }
            long fileOffset = offsetIndex.getOffset(p);
            int compressedPageSize = offsetIndex.getCompressedPageSize(p);
            ByteBuffer pageBytes = source.slice(fileOffset, compressedPageSize, column.getPath().toDotString(), p);
            DataPage decoded = parseDataPageFromSlice(
                pageBytes,
                primitiveType,
                pageStartRow,
                (int) (pageEndRow - pageStartRow),
                column.getPath().toDotString(),
                rowGroupOrdinal
            );
            // Pair every queued page with its firstRowIndex from the offset index. V1 pages also
            // carry it via DataPageV1's 9-arg constructor, but pairing here is cheap and keeps
            // V1 and V2 on a single, uniform code path through PrefetchedPageReader.
            pages.add(new PrefetchedPageReader.CompressedPage(decoded, pageStartRow));
            valueCount += decoded.getValueCount();
        }
        return new PrefetchedPageReader(decompressor, breaker, pages, dictPage, valueCount, decodeBudget, column.getCodec());
    }

    /**
     * Sequential path: walk the fully prefetched column chunk page-by-page until every value is
     * covered. Used when no offset index is available. A flat column with a real {@link RowRanges}
     * enqueues only overlapping pages and stamps each page's first row, so a dropped prefix is not
     * decompressed and is not mistaken for row 0. A repeated column keeps every page: its header
     * counts values, not rows.
     */
    private static PrefetchedPageReader buildSequential(
        ColumnChunkMetaData column,
        PrimitiveType primitiveType,
        PrefetchedSource source,
        BytesInputDecompressor decompressor,
        CircuitBreaker breaker,
        int rowGroupOrdinal,
        ParquetDecodeBudget decodeBudget,
        @Nullable RowRanges rowRanges,
        boolean valuesAreRows
    ) {
        long startingPos = column.getStartingPos();
        long totalSize = column.getTotalSize();
        long totalValues = column.getValueCount();
        boolean filterPages = valuesAreRows && rowRanges != null && rowRanges.isAll() == false && rowRanges.isEmpty() == false;
        long stopAt = filterPages ? rowRanges.rangeEnd(rowRanges.rangeCount() - 1) : Long.MAX_VALUE;
        try (ByteBufferPageHeaderStream stream = source.openStream(startingPos, totalSize, column.getPath().toDotString())) {
            DictionaryPage dictPage = null;
            long valueCount = 0;
            long seenValues = 0;
            long rowCursor = 0;
            List<PrefetchedPageReader.CompressedPage> pages = new ArrayList<>();
            // Loop on value count rather than byte count: total_compressed_size in the column
            // metadata occasionally undercounts actual on-disk page bytes (CRC/padding), so a
            // byte-based loop can spuriously continue into bytes that belong to the next column.
            // parquet-mr uses the same value-count termination in ColumnChunkPageReadStore.
            while (seenValues < totalValues) {
                PageHeader header = readPageHeader(stream, column.getPath().toDotString(), rowGroupOrdinal);
                int compressedPageSize = header.getCompressed_page_size();
                ByteBuffer payload = stream.readPayload(compressedPageSize);

                if (header.type == PageType.DICTIONARY_PAGE) {
                    if (dictPage != null) {
                        throw new IllegalStateException(
                            "Multiple dictionary pages found for column ["
                                + column.getPath().toDotString()
                                + "] in row group ["
                                + rowGroupOrdinal
                                + "]"
                        );
                    }
                    dictPage = makeDictionaryPage(header, payload, column.getPath().toDotString(), rowGroupOrdinal);
                } else if (header.type == PageType.DATA_PAGE || header.type == PageType.DATA_PAGE_V2) {
                    long pageValues = dataPageValueCount(header);
                    if (filterPages) {
                        long pageRows = dataPageRowCount(header);
                        if (rowRanges.overlaps(rowCursor, rowCursor + pageRows)) {
                            int indexRows = pageRows > Integer.MAX_VALUE ? -1 : (int) pageRows;
                            long firstRow = indexRows >= 0 ? rowCursor : -1L;
                            DataPage page = makeDataPage(
                                header,
                                payload,
                                primitiveType,
                                firstRow,
                                indexRows,
                                column.getPath().toDotString(),
                                rowGroupOrdinal
                            );
                            pages.add(new PrefetchedPageReader.CompressedPage(page, firstRow));
                            valueCount += page.getValueCount();
                        }
                        rowCursor += pageRows;
                        seenValues += pageValues;
                        if (rowCursor >= stopAt) {
                            break;
                        }
                    } else {
                        DataPage page = makeDataPage(
                            header,
                            payload,
                            primitiveType,
                            -1L,
                            -1,
                            column.getPath().toDotString(),
                            rowGroupOrdinal
                        );
                        // No row index: PageColumnReader treats the page as starting at the cursor.
                        pages.add(new PrefetchedPageReader.CompressedPage(page, -1L));
                        valueCount += page.getValueCount();
                        seenValues += page.getValueCount();
                    }
                }
            }
            return new PrefetchedPageReader(decompressor, breaker, pages, dictPage, valueCount, decodeBudget, column.getCodec());
        } catch (IOException e) {
            throw ParquetReadFailures.wrap(
                e,
                "Failed to read column [" + column.getPath().toDotString() + "] in row group [" + rowGroupOrdinal + "]"
            );
        }
    }

    /** Values in a data-page header. A non-data header counts as none. */
    private static long dataPageValueCount(PageHeader header) {
        if (header.type == PageType.DATA_PAGE && header.data_page_header != null) {
            return header.data_page_header.num_values;
        }
        if (header.type == PageType.DATA_PAGE_V2 && header.data_page_header_v2 != null) {
            return header.data_page_header_v2.num_values;
        }
        return 0;
    }

    /**
     * Rows in a data-page header. For a non-repeated column a v1 page's value count is its row count.
     * A v2 header carries the row count directly.
     */
    private static long dataPageRowCount(PageHeader header) {
        if (header.type == PageType.DATA_PAGE_V2 && header.data_page_header_v2 != null) {
            return header.data_page_header_v2.num_rows;
        }
        return dataPageValueCount(header);
    }

    private static DictionaryPage readDictionaryPageIfPresent(
        ColumnChunkMetaData column,
        PrefetchedSource source,
        int rowGroupOrdinal,
        OffsetIndex offsetIndex
    ) {
        if (offsetIndex.getPageCount() <= 0) {
            return null;
        }
        CoalescedRangeReader.ByteRange dictRange = ColumnChunkPrefetcher.dictionaryPageRange(column, offsetIndex.getOffset(0));
        if (dictRange == null) {
            return null;
        }
        ByteBuffer dictSlice = source.slice(dictRange.offset(), (int) dictRange.length(), column.getPath().toDotString(), -1);
        InputStream stream = bufferAsStream(dictSlice);
        try {
            int before = stream.available();
            PageHeader header = readPageHeader(stream, column.getPath().toDotString(), rowGroupOrdinal);
            int headerLen = before - stream.available();
            int compressedPageSize = header.getCompressed_page_size();
            ByteBuffer payload = sliceFromBuffer(dictSlice, headerLen, compressedPageSize);
            if (header.type != PageType.DICTIONARY_PAGE) {
                throw new IllegalStateException(
                    "Expected dictionary page at offset ["
                        + dictRange.offset()
                        + "] for column ["
                        + column.getPath().toDotString()
                        + "] in row group ["
                        + rowGroupOrdinal
                        + "] but got ["
                        + header.type
                        + "]"
                );
            }
            return makeDictionaryPage(header, payload, column.getPath().toDotString(), rowGroupOrdinal);
        } catch (IOException e) {
            throw ParquetReadFailures.wrap(
                e,
                "Failed to parse dictionary page for column [" + column.getPath().toDotString() + "] in row group [" + rowGroupOrdinal + "]"
            );
        }
    }

    private static DataPage parseDataPageFromSlice(
        ByteBuffer pageSlice,
        PrimitiveType primitiveType,
        long firstRowIndex,
        int indexRowCount,
        String path,
        int rowGroupOrdinal
    ) {
        InputStream stream = bufferAsStream(pageSlice);
        try {
            int before = stream.available();
            PageHeader header = readPageHeader(stream, path, rowGroupOrdinal);
            int headerLen = before - stream.available();
            int compressedPageSize = header.getCompressed_page_size();
            ByteBuffer payload = sliceFromBuffer(pageSlice, headerLen, compressedPageSize);
            return makeDataPage(header, payload, primitiveType, firstRowIndex, indexRowCount, path, rowGroupOrdinal);
        } catch (IOException e) {
            throw ParquetReadFailures.wrap(
                e,
                "Failed to parse page header for column [" + path + "] in row group [" + rowGroupOrdinal + "]"
            );
        }
    }

    private static DataPage makeDataPage(
        PageHeader header,
        ByteBuffer payload,
        PrimitiveType primitiveType,
        long firstRowIndex,
        int indexRowCount,
        String path,
        int rowGroupOrdinal
    ) {
        if (header.type == PageType.DATA_PAGE) {
            DataPageHeader dph = header.data_page_header;
            requirePageHeaderStruct(dph, header.type, "data_page_header", path, rowGroupOrdinal);
            Encoding rl = METADATA_CONVERTER.getEncoding(dph.repetition_level_encoding);
            Encoding dl = METADATA_CONVERTER.getEncoding(dph.definition_level_encoding);
            Encoding values = METADATA_CONVERTER.getEncoding(dph.encoding);
            // Per-page statistics in the page header are not consumed downstream (PageColumnReader
            // and the optimized iterator only look at row-group level stats and the column index),
            // so building an empty Statistics is cheaper than parsing header.statistics.
            Statistics<?> stats = Statistics.getBuilderForReading(primitiveType).build();
            BytesInput compressed = bytesInputFrom(payload);
            if (firstRowIndex >= 0 && indexRowCount >= 0) {
                return new DataPageV1(
                    compressed,
                    dph.num_values,
                    header.uncompressed_page_size,
                    firstRowIndex,
                    indexRowCount,
                    stats,
                    rl,
                    dl,
                    values
                );
            }
            return new DataPageV1(compressed, dph.num_values, header.uncompressed_page_size, stats, rl, dl, values);
        }
        if (header.type == PageType.DATA_PAGE_V2) {
            DataPageHeaderV2 dph = header.data_page_header_v2;
            requirePageHeaderStruct(dph, header.type, "data_page_header_v2", path, rowGroupOrdinal);
            Encoding dataEnc = METADATA_CONVERTER.getEncoding(dph.encoding);
            // See note on per-page stats above (V1 branch).
            Statistics<?> stats = Statistics.getBuilderForReading(primitiveType).build();
            int rlBytes = dph.repetition_levels_byte_length;
            int dlBytes = dph.definition_levels_byte_length;
            int compressedPayloadSize = header.compressed_page_size;
            int dataCompressedSize = compressedPayloadSize - rlBytes - dlBytes;
            BytesInput rlInput = bytesInputFromSlice(payload, 0, rlBytes);
            BytesInput dlInput = bytesInputFromSlice(payload, rlBytes, dlBytes);
            BytesInput dataInput = bytesInputFromSlice(payload, rlBytes + dlBytes, dataCompressedSize);
            // DataPageV2's firstRowIndex-aware constructor is package-private and the
            // DataPageV2.uncompressed(... firstRowIndex ...) factory marks the page as
            // already-decompressed, which we need to defer until PrefetchedPageReader.decompressV2
            // runs. We therefore use the public constructor which drops firstRowIndex, and pair
            // each DataPage with its firstRowIndex via PrefetchedPageReader.CompressedPage so the
            // decompression step can splice it back in via DataPageV2.uncompressed(... firstRowIndex
            // ..., decompressedData, ...). PageColumnReader DOES consult page.getFirstRowIndex()
            // for V2 pages (it's defined on the DataPage base class), so without this pairing
            // the filtered builder path would silently drop all queued V2 pages whose
            // firstRowIndex > 0.
            return new DataPageV2(
                dph.num_rows,
                dph.num_nulls,
                dph.num_values,
                rlInput,
                dlInput,
                dataEnc,
                dataInput,
                header.uncompressed_page_size,
                stats,
                dph.is_compressed
            );
        }
        throw malformedPage(path, rowGroupOrdinal, "declared type [" + header.type + "] is not a data page");
    }

    private static DictionaryPage makeDictionaryPage(PageHeader header, ByteBuffer payload, String path, int rowGroupOrdinal) {
        DictionaryPageHeader dph = header.dictionary_page_header;
        requirePageHeaderStruct(dph, header.type, "dictionary_page_header", path, rowGroupOrdinal);
        Encoding encoding = METADATA_CONVERTER.getEncoding(dph.encoding);
        // PrefetchedPageReader takes the breaker-accounted defensive copy. Keep this page as a
        // zero-copy alias until construction so the charge always precedes the allocation.
        return new DictionaryPage(bytesInputFrom(payload), header.uncompressed_page_size, dph.num_values, encoding);
    }

    /**
     * Random-access source of column page bytes backed by breaker-accounted prefetched chunks.
     */
    private static final class PrefetchedSource {
        private final NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> chunks;
        private final int rowGroupOrdinal;

        PrefetchedSource(NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> chunks, int rowGroupOrdinal) {
            this.chunks = chunks;
            this.rowGroupOrdinal = rowGroupOrdinal;
        }

        ByteBuffer slice(long fileOffset, int length, String columnPath, int pageIndex) {
            ColumnChunkPrefetcher.PrefetchedChunk chunk = ColumnChunkPrefetcher.findCoveringChunk(chunks, fileOffset, length);
            if (chunk == null) {
                throw new IllegalStateException(
                    "prefetched data does not cover offset="
                        + fileOffset
                        + " length="
                        + length
                        + " column="
                        + columnPath
                        + " page="
                        + pageIndex
                        + " rowGroup="
                        + rowGroupOrdinal
                );
            }
            return chunk.slice(fileOffset, length);
        }

        ByteBufferPageHeaderStream openStream(long fileOffset, long totalLength, String columnPath) {
            ByteBuffer slice = slice(fileOffset, (int) totalLength, columnPath, -1);
            return new ByteBufferPageHeaderStream(slice);
        }
    }

    /**
     * Pure in-memory variant: wraps a prefetched buffer and reads page headers + payloads via
     * cursor advance, no I/O at all.
     */
    private static final class ByteBufferPageHeaderStream extends InputStream {
        private final ByteBuffer buffer;

        ByteBufferPageHeaderStream(ByteBuffer buffer) {
            this.buffer = buffer;
        }

        @Override
        public int read() {
            if (buffer.hasRemaining() == false) {
                return -1;
            }
            return buffer.get() & 0xFF;
        }

        @Override
        public int read(byte[] b, int off, int len) {
            if (len == 0) {
                return 0;
            }
            int available = buffer.remaining();
            if (available == 0) {
                return -1;
            }
            int toRead = Math.min(len, available);
            buffer.get(b, off, toRead);
            return toRead;
        }

        @Override
        public int available() {
            return buffer.remaining();
        }

        ByteBuffer readPayload(int length) throws IOException {
            if (length < 0) {
                throw new IOException("Negative compressed page size " + length);
            }
            if (buffer.remaining() < length) {
                throw new IOException("Need " + length + " payload bytes but only " + buffer.remaining() + " remain");
            }
            ByteBuffer slice = buffer.slice();
            slice.limit(length);
            buffer.position(buffer.position() + length);
            return slice;
        }

        @Override
        public void close() {}
    }

    // ---------------- ByteBuffer / BytesInput helpers ----------------

    private static InputStream bufferAsStream(ByteBuffer buffer) {
        // Util.readPageHeader needs an InputStream. Heap buffers can be wrapped zero-copy via
        // ByteArrayInputStream. Direct buffers use ByteBufferPageHeaderStream to avoid copying
        // the entire page just to parse a ~20-byte header.
        if (buffer.hasArray()) {
            return new ByteArrayInputStream(buffer.array(), buffer.arrayOffset() + buffer.position(), buffer.remaining());
        }
        return new ByteBufferPageHeaderStream(buffer.duplicate());
    }

    private static ByteBuffer sliceFromBuffer(ByteBuffer source, int offsetFromPosition, int length) {
        ByteBuffer dup = source.duplicate();
        dup.position(source.position() + offsetFromPosition);
        dup.limit(dup.position() + length);
        return dup.slice();
    }

    static BytesInput bytesInputFrom(ByteBuffer buffer) {
        if (buffer.hasArray()) {
            return BytesInput.from(buffer.array(), buffer.arrayOffset() + buffer.position(), buffer.remaining());
        }
        // Direct buffer: wrap as-is so uncompressed pages alias I/O (no copy). Compressed codecs
        // see the original slice. This fall-through is for allocator-backed test buffers.
        return BytesInput.from(buffer.duplicate());
    }

    static BytesInput bytesInputFromSlice(ByteBuffer source, int offsetFromPosition, int length) {
        if (length == 0) {
            return BytesInput.empty();
        }
        if (source.hasArray()) {
            return BytesInput.from(source.array(), source.arrayOffset() + source.position() + offsetFromPosition, length);
        }
        // Direct buffer: slice without copying.
        ByteBuffer slice = source.duplicate();
        slice.position(source.position() + offsetFromPosition);
        slice.limit(slice.position() + length);
        return BytesInput.from(slice.slice());
    }

    /**
     * {@link Util#readPageHeader} raises the parquet-format library's unchecked metadata
     * rejection for values it already knows are illegal (negative compressed size, etc.).
     * Translate at the call site — do not add that type to {@code MALFORMED_DATA_EXCEPTIONS}.
     */
    private static PageHeader readPageHeader(InputStream stream, String path, int rowGroupOrdinal) throws IOException {
        try {
            return Util.readPageHeader(stream);
        } catch (InvalidParquetMetadataException e) {
            String detail = e.getMessage();
            throw malformedPage(path, rowGroupOrdinal, detail == null || detail.isEmpty() ? e.getClass().getSimpleName() : detail, e);
        }
    }

    /**
     * A page header whose declared {@link PageType} does not carry the matching struct is corrupt
     * input, not a broken invariant. {@link IllegalArgumentException} classifies as HTTP 400.
     */
    private static void requirePageHeaderStruct(Object struct, PageType declared, String structName, String path, int rowGroupOrdinal) {
        if (struct == null) {
            throw malformedPage(path, rowGroupOrdinal, "declared type [" + declared + "] but " + structName + " is missing");
        }
    }

    private static IllegalArgumentException malformedPage(String path, int rowGroupOrdinal, String detail) {
        return malformedPage(path, rowGroupOrdinal, detail, null);
    }

    private static IllegalArgumentException malformedPage(String path, int rowGroupOrdinal, String detail, Throwable cause) {
        return new IllegalArgumentException(
            "Malformed Parquet page for column [" + path + "] in row group [" + rowGroupOrdinal + "]: " + detail,
            cause
        );
    }
}
