/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.crypto.InternalFileDecryptor;
import org.apache.parquet.format.ColumnChunk;
import org.apache.parquet.format.ColumnMetaData;
import org.apache.parquet.format.FileMetaData;
import org.apache.parquet.format.RowGroup;
import org.apache.parquet.format.Statistics;
import org.apache.parquet.format.converter.ParquetMetadataConverter;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * A parsed Parquet footer plus the thrift exactness bits parquet-java drops.
 * A truncated string bound is still a sound row-group skip, but it is not a MIN or MAX answer,
 * and {@link ParquetMetadata} cannot say which bounds were shortened.
 */
final class ParsedParquetFooter {

    private final ParquetMetadata metadata;
    private final BoundExactness exactness;
    private final long footerStart;

    ParsedParquetFooter(ParquetMetadata metadata, BoundExactness exactness, long footerStart) {
        this.metadata = metadata;
        this.exactness = exactness == null ? BoundExactness.NONE : exactness;
        this.footerStart = footerStart;
    }

    /** A footer seeded by tests, or any footer whose flags were not captured. Every bound stays servable. */
    static ParsedParquetFooter withoutExactness(ParquetMetadata metadata) {
        return new ParsedParquetFooter(metadata, BoundExactness.NONE, -1L);
    }

    ParquetMetadata metadata() {
        return metadata;
    }

    BoundExactness exactness() {
        return exactness;
    }

    /** File byte offset where the Thrift footer begins, or {@code -1L} when unknown. */
    long footerStart() {
        return footerStart;
    }

    /**
     * Per row group, per physical column: true when the thrift flag is set and false.
     * An unset flag is not inexact. A lookup past the captured columns is not inexact,
     * so a mismatched footer cannot mark the wrong column.
     */
    static final class BoundExactness {
        static final BoundExactness NONE = new BoundExactness(new boolean[0][], new boolean[0][]);

        private final boolean[][] minInexact;
        private final boolean[][] maxInexact;

        private BoundExactness(boolean[][] minInexact, boolean[][] maxInexact) {
            this.minInexact = minInexact;
            this.maxInexact = maxInexact;
        }

        boolean minInexact(int rowGroup, int column) {
            return inexact(minInexact, rowGroup, column);
        }

        boolean maxInexact(int rowGroup, int column) {
            return inexact(maxInexact, rowGroup, column);
        }

        /**
         * True when each block has the same number of columns as the thrift row group the bits were copied from.
         * The metadata filter has already narrowed that object, so conversion that drops a block or a column
         * is what diverges the indexes; those bits must not be applied.
         */
        boolean matches(ParquetMetadata metadata) {
            List<BlockMetaData> blocks = metadata.getBlocks();
            if (blocks.size() != minInexact.length) {
                return false;
            }
            for (int i = 0; i < blocks.size(); i++) {
                if (blocks.get(i).getColumns().size() != minInexact[i].length) {
                    return false;
                }
            }
            return true;
        }

        static BoundExactness fromThrift(FileMetaData meta) {
            if (meta == null || meta.isSetRow_groups() == false) {
                return NONE;
            }
            List<RowGroup> groups = meta.getRow_groups();
            boolean[][] min = new boolean[groups.size()][];
            boolean[][] max = new boolean[groups.size()][];
            boolean any = false;
            for (int g = 0; g < groups.size(); g++) {
                List<ColumnChunk> cols = groups.get(g).getColumns();
                int n = cols == null ? 0 : cols.size();
                min[g] = new boolean[n];
                max[g] = new boolean[n];
                for (int c = 0; c < n; c++) {
                    ColumnChunk chunk = cols.get(c);
                    if (chunk == null || chunk.isSetMeta_data() == false) {
                        continue;
                    }
                    ColumnMetaData columnMeta = chunk.getMeta_data();
                    if (columnMeta == null || columnMeta.isSetStatistics() == false) {
                        continue;
                    }
                    Statistics stats = columnMeta.getStatistics();
                    if (stats == null) {
                        continue;
                    }
                    if (stats.isSetIs_min_value_exact() && stats.isIs_min_value_exact() == false) {
                        min[g][c] = true;
                        any = true;
                    }
                    if (stats.isSetIs_max_value_exact() && stats.isIs_max_value_exact() == false) {
                        max[g][c] = true;
                        any = true;
                    }
                }
            }
            return any ? new BoundExactness(min, max) : NONE;
        }

        private static boolean inexact(boolean[][] bits, int rowGroup, int column) {
            if (rowGroup < 0 || rowGroup >= bits.length) {
                return false;
            }
            boolean[] row = bits[rowGroup];
            if (column < 0 || column >= row.length) {
                return false;
            }
            return row[column];
        }
    }

    /**
     * Keeps the exactness bits {@code readParquetMetadata} would otherwise drop. The four-arg
     * {@code fromParquetMetadata} is the conversion {@code readParquetMetadata} calls after the offset map exists.
     */
    static final class ExactnessCapturingConverter extends ParquetMetadataConverter {
        private BoundExactness exactness = BoundExactness.NONE;

        ExactnessCapturingConverter(ParquetReadOptions options) {
            super(options);
        }

        @Override
        public ParquetMetadata fromParquetMetadata(
            FileMetaData fileMetaData,
            InternalFileDecryptor fileDecryptor,
            boolean encrypted,
            Map<RowGroup, Long> rowGroupOffsets
        ) throws IOException {
            BoundExactness captured = BoundExactness.fromThrift(fileMetaData);
            ParquetMetadata converted = super.fromParquetMetadata(fileMetaData, fileDecryptor, encrypted, rowGroupOffsets);
            this.exactness = captured.matches(converted) ? captured : BoundExactness.NONE;
            return converted;
        }

        BoundExactness exactness() {
            return exactness;
        }
    }
}
