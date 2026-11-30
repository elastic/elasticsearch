/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.datasources.NodeByteBudgetService;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;

import java.io.Closeable;
import java.io.IOException;
import java.util.List;
import java.util.function.Consumer;

/**
 * Public entry point for reading the columns of a Parquet file, for plugins that extend this one, such as a Lucene doc values
 * format. It gives them the decoding, coalesced I/O and type coercion of the ES|QL reader without an ES|QL scan.
 * <p>
 * The way to read is a {@link ParquetColumnCursor}: one column of one row group, forward only, with a batch {@code read} of the
 * rows the caller wants and a one-pass {@code filter}. A cursor decodes each page once, whether the caller asks for every row of
 * it or a few, so there is no separate path for isolated rows.
 * <p>
 * Threading: an instance is not thread-safe. Use one instance per thread, and close it to release the format reader if this
 * instance created it.
 */
public final class ParquetPositionalReader implements Closeable {

    private static final int CURSOR_SCAN_BATCH_SIZE = 4096;

    private final StorageObject storageObject;
    private final ParquetFormatReader formatReader;
    private final ParquetMetadata footer;
    private final long rowCount;
    @Nullable
    private final Consumer<String> warningSink;
    /** Whether {@link #close()} closes the format reader: only when this reader created it. */
    private final boolean ownsFormatReader;

    private ParquetPositionalReader(
        StorageObject storageObject,
        ParquetFormatReader formatReader,
        ParquetMetadata footer,
        @Nullable Consumer<String> warningSink,
        boolean ownsFormatReader
    ) {
        this.ownsFormatReader = ownsFormatReader;
        this.storageObject = storageObject;
        this.formatReader = formatReader;
        this.footer = footer;
        this.warningSink = warningSink;
        long rows = 0;
        for (BlockMetaData block : footer.getBlocks()) {
            rows += block.getRowCount();
        }
        this.rowCount = rows;
    }

    /**
     * Reads and parses the footer of a file. Callers that open many readers over one file (one per doc values iterator, for example)
     * read the footer once here and pass it to {@link #open(StorageObject, BlockFactory, Settings, Consumer, ParquetMetadata)}.
     */
    public static ParquetMetadata readFooter(StorageObject storageObject, BlockFactory blockFactory, Settings settings) throws IOException {
        try (
            ParquetFileReader fileReader = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(storageObject, FooterByteCache.fromSettings(settings), blockFactory.breaker()),
                PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
            )
        ) {
            return fileReader.getFooter();
        }
    }

    /** Opens a reader over one Parquet file, reading the footer first. See the overload that takes a footer. */
    public static ParquetPositionalReader open(
        StorageObject storageObject,
        BlockFactory blockFactory,
        Settings settings,
        @Nullable Consumer<String> warningSink
    ) throws IOException {
        return open(storageObject, blockFactory, settings, warningSink, readFooter(storageObject, blockFactory, settings));
    }

    /**
     * Opens a reader over one Parquet file with a footer that the caller already read.
     *
     * @param storageObject the file; the caller keeps ownership and closes it after this reader
     * @param blockFactory  supplies the circuit breaker that charges the I/O buffers
     * @param settings      ES|QL external source settings, or {@link Settings#EMPTY}
     * @param warningSink   receives read-time warnings (for example a failed coercion), or {@code null} to emit them
     *                      as response headers
     * @param footer        the footer of exactly this file, from {@link #readFooter}; it is shared, never modified
     */
    public static ParquetPositionalReader open(
        StorageObject storageObject,
        BlockFactory blockFactory,
        Settings settings,
        @Nullable Consumer<String> warningSink,
        ParquetMetadata footer
    ) {
        return new ParquetPositionalReader(storageObject, new ParquetFormatReader(settings, blockFactory), footer, warningSink, true);
    }

    /**
     * Opens a reader that shares a {@link ParquetFormatReader} with other readers. The format reader holds the caches of parsed
     * footers and of footer bytes, which a large footer makes expensive to rebuild, and it is built to be shared by concurrent
     * readers. A caller that opens many readers over one file, such as a doc values producer, creates one format reader and passes it
     * to each, and the footer is then parsed once for all of them instead of once for each cursor.
     *
     * @param formatReader a reader from {@link #newFormatReader}; this reader does not close it
     */
    public static ParquetPositionalReader open(
        StorageObject storageObject,
        ParquetFormatReader formatReader,
        ParquetMetadata footer,
        @Nullable Consumer<String> warningSink
    ) {
        return new ParquetPositionalReader(storageObject, formatReader, footer, warningSink, false);
    }

    /**
     * Creates the format reader that readers of one file share, see
     * {@link #open(StorageObject, ParquetFormatReader, ParquetMetadata, Consumer)}.
     *
     * <p>The reader gets a byte budget that never refuses. A cursor asks the node's I/O byte budget for a ticket for its row group
     * and keeps it until it is closed. The ES|QL driver copes with a full budget by parking and resuming when a ticket is free, but a
     * caller that reads synchronously, such as a Lucene iterator, can only block, and the threads that hold tickets are blocked the
     * same way, so a full budget is a deadlock. The price is that the cursors of a caller are not limited by the budget, so the caller
     * must bound them itself and must not leave them open.
     */
    public static ParquetFormatReader newFormatReader(Settings settings, BlockFactory blockFactory) {
        return new ParquetFormatReader(settings, blockFactory, new NodeByteBudgetService(Long.MAX_VALUE / 4));
    }

    /** Number of rows in the file. */
    public long rowCount() {
        return rowCount;
    }

    /** The file footer, for callers that need the schema or row group statistics. */
    public ParquetMetadata footer() {
        return footer;
    }

    /**
     * Opens a cursor over one column of one row group, at the row {@code startRow} of the group. The pages that lie wholly before
     * that row are not decompressed. The caller owns the cursor and must close it.
     *
     * @param rowGroup the index of the row group in {@link #footer()}
     * @param startRow the row of the group that the first read may start at
     */
    public ParquetColumnCursor openCursor(String column, int rowGroup, int startRow) throws IOException {
        int groupRows = Math.toIntExact(footer.getBlocks().get(rowGroup).getRowCount());
        if (startRow < 0 || startRow >= groupRows) {
            throw new IllegalArgumentException(
                "row [" + startRow + "] is outside row group [" + rowGroup + "] of [" + groupRows + "] rows"
            );
        }
        // The batch size only bounds the scan's own batches, which a cursor does not use: it reads the rows it is asked for.
        CloseableIterator<Page> scan = scanRowGroup(column, rowGroup, startRow, CURSOR_SCAN_BATCH_SIZE);
        if (scan instanceof OptimizedParquetColumnIterator optimized) {
            return new ParquetColumnCursor(optimized, rowGroup, groupRows, startRow);
        }
        scan.close();
        throw new UnsupportedOperationException("column [" + column + "] cannot be read by a cursor, its scan is [" + scan + "]");
    }

    /**
     * Scans one column of one row group forward, one batch of at most {@code batchSize} rows at a time, starting at the row
     * {@code startRow} of the group. The pages before it are not decoded and not returned, and the pages that lie wholly before it
     * are not even decompressed. The caller owns the iterator and the pages it returns.
     *
     * @param rowGroup the index of the row group in {@link #footer()}
     * @param startRow the row of the group to start at, {@code 0} for the first row; a row beyond the group gives an empty scan
     */
    public CloseableIterator<Page> scanRowGroup(String column, int rowGroup, long startRow, int batchSize) throws IOException {
        BlockMetaData block = footer.getBlocks().get(rowGroup);
        // The range is the group's bytes; naming the group saves the reader a search of the footer on every scan.
        long start = block.getStartingPos();
        long end = start + block.getCompressedSize();
        return formatReader.readRowGroup(
            storageObject,
            new RangeReadContext(List.of(column), batchSize, start, end, List.of(), ErrorPolicy.PERMISSIVE, warningSink),
            footer,
            rowGroup,
            startRow
        );
    }

    @Override
    public void close() throws IOException {
        if (ownsFormatReader) {
            formatReader.close();
        }
    }
}
