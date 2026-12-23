/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.benchmark.index.codec.columnar;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LogByteSizeMergePolicy;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.columnar.ColumNARDocValuesFormat;
import org.elasticsearch.columnar.ColumnarFieldType;
import org.elasticsearch.columnar.FormatVersion;
import org.elasticsearch.columnar.numeric.NumericPipeline;
import org.elasticsearch.columnar.string.DictionaryPolicy;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.columnar.string.StringColumnOptionsSelector;
import org.elasticsearch.columnar.string.SummaryPolicy;
import org.elasticsearch.columnar.substrate.ChunkBounds;
import org.elasticsearch.index.codec.Elasticsearch96Codec;

import java.io.IOException;

/** What closes a chunk of a plain column in the skip benchmarks, and how a column is written with it. */
public enum PlainSkipChunks {

    /** The chunks of a {@code vectordb_columnar} index. */
    SMALL_32K_128(32 * 1024, 128),
    MEDIUM_128K_4096(128 * 1024, 4096),
    DEFAULT_512K_16384(512 * 1024, 16384);

    private final int bytes;
    private final int values;

    PlainSkipChunks(int bytes, int values) {
        this.bytes = bytes;
        this.values = values;
    }

    /** Writes {@code values} as one plain segment with these chunks and the given chunk bound settings. */
    void write(Directory directory, BytesRef[] values, boolean chunkRanges) throws IOException {
        writeSegments(directory, values, 1, chunkRanges);
    }

    /** Writes {@code values} as {@code segments} plain segments of equal size, in order. */
    void writeSegments(Directory directory, BytesRef[] values, int segments, boolean chunkRanges) throws IOException {
        final IndexWriterConfig config = config(chunkRanges).setMergePolicy(NoMergePolicy.INSTANCE)
            .setMaxBufferedDocs(Integer.MAX_VALUE)
            .setRAMBufferSizeMB(IndexWriterConfig.DISABLE_AUTO_FLUSH);
        final FieldType type = new FieldType();
        type.setDocValuesType(DocValuesType.BINARY);
        type.freeze();
        final int perSegment = Math.ceilDiv(values.length, segments);
        try (IndexWriter writer = new IndexWriter(directory, config)) {
            for (int i = 0; i < values.length; i++) {
                final Document document = new Document();
                document.add(new Field(StringFormat.FIELD, StringFormat.payload(values[i]), type));
                writer.addDocument(document);
                if (i % perSegment == perSegment - 1) {
                    writer.flush();
                }
            }
        }
    }

    /** Merges the segments in {@code directory} into one, keeping the order of their documents. */
    void merge(Directory directory, boolean chunkRanges) throws IOException {
        final LogByteSizeMergePolicy policy = new LogByteSizeMergePolicy();
        try (IndexWriter writer = new IndexWriter(directory, config(chunkRanges).setMergePolicy(policy))) {
            writer.forceMerge(1);
        }
    }

    /** The bytes of the skip index files in {@code directory}. */
    static long skipBytes(Directory directory) throws IOException {
        long bytes = 0;
        for (String file : directory.listAll()) {
            if (file.endsWith(".cns")) {
                bytes += directory.fileLength(file);
            }
        }
        return bytes;
    }

    private IndexWriterConfig config(boolean chunkRanges) {
        final StringColumnOptions.Sizes defaults = StringColumnOptions.DEFAULT_SIZES;
        final StringColumnOptions options = StringColumnOptions.DEFAULT.withPolicies(DictionaryPolicy.NONE, SummaryPolicy.NONE)
            .withSizes(
                new StringColumnOptions.Sizes(
                    defaults.valuesPerBlock(),
                    new ChunkBounds(bytes, values),
                    defaults.escapeChunks(),
                    defaults.packedOrdinalBlockSize(),
                    defaults.compressedOrdinalBlockSize(),
                    defaults.escapeRankBlockSize(),
                    defaults.slotCountsBlockSize(),
                    defaults.lengthBlockSize()
                )
            )
            .withChunkRanges(chunkRanges);
        final DocValuesFormat format = new ColumNARDocValuesFormat(
            (field, type) -> NumericPipeline::defaultPipeline,
            field -> ColumnarFieldType.STRING,
            ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
            StringColumnOptionsSelector.always(options),
            FormatVersion.CURRENT
        );
        final Codec codec = new Elasticsearch96Codec() {
            @Override
            public DocValuesFormat getDocValuesFormatForField(String field) {
                return format;
            }
        };
        // TODO: LUCENE11 (https://github.com/elastic/elasticsearch/issues/163164):
        // merge may pack .cfs under Lucene's 64MB default; need a 0-byte CompoundFormat cutoff
        final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(codec).setUseCompoundFile(false);
        iwc.getCodec().compoundFormat().setShouldUseCompoundFile(false);
        return iwc;
    }
}
