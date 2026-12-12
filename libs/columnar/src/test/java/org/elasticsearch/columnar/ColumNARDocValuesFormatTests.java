/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar;

import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.codecs.DocValuesProducer;
import org.apache.lucene.codecs.perfield.PerFieldDocValuesFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.elasticsearch.columnar.numeric.NumericBinaryPayload;
import org.elasticsearch.columnar.numeric.NumericPipeline;
import org.elasticsearch.columnar.numeric.NumericPipelineSelector;
import org.elasticsearch.columnar.string.DictionaryPolicy;
import org.elasticsearch.columnar.string.StringBinaryPayload;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.columnar.string.SummaryPolicy;
import org.elasticsearch.columnar.substrate.ChunkBounds;
import org.elasticsearch.lucene.store.DocValuesDiskUsage;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

public class ColumNARDocValuesFormatTests extends ESTestCase {

    public void testInvalidBlockSizeRejected() {
        final NumericPipelineSelector sel = (f, t) -> NumericPipeline::defaultPipeline;
        for (int bs : new int[] { 0, -1, 64, 127, 384, 640, ColumNARDocValuesFormat.MAX_BLOCK_SIZE * 2 }) {
            final int blockSize = bs;
            expectThrows(
                IllegalArgumentException.class,
                () -> new ColumNARDocValuesFormat(sel, field -> ColumnarFieldType.LONG, blockSize)
            );
        }
    }

    public void testReadOnlySpiConstructorRejectsWrites() throws IOException {
        try (Directory dir = newDirectory()) {
            final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(ColumnarTestUtils.columnarCodec(new ColumNARDocValuesFormat()));
            try (IndexWriter writer = new IndexWriter(dir, iwc)) {
                final Document doc = new Document();
                doc.add(new Field("value", new BytesRef(new byte[] { 0 }), ColumnarTestUtils.columnarBinaryFieldType()));
                writer.addDocument(doc);
                final IllegalStateException e = expectThrows(IllegalStateException.class, writer::commit);
                assertThat(e.getMessage(), containsString("read-only SPI constructor"));
            }
        }
    }

    private static final Map<String, String> COLUMN_FILE_CODECS = Map.of(
        ColumNARDocValuesFormat.META_EXTENSION,
        ColumNARDocValuesFormat.META_CODEC,
        ColumNARDocValuesFormat.DATA_EXTENSION,
        ColumNARDocValuesFormat.DATA_CODEC,
        ColumNARDocValuesFormat.SKIP_EXTENSION,
        ColumNARDocValuesFormat.SKIP_CODEC,
        ColumNARDocValuesFormat.ADDRESSING_EXTENSION,
        ColumNARDocValuesFormat.ADDRESSING_CODEC,
        ColumNARDocValuesFormat.LENGTHS_EXTENSION,
        ColumNARDocValuesFormat.LENGTHS_CODEC,
        ColumNARDocValuesFormat.NAVIGATION_EXTENSION,
        ColumNARDocValuesFormat.NAVIGATION_CODEC
    );

    private static final String PLAIN_VARIABLE_FIELD = "string_plain_variable";
    private static final String PLAIN_FIXED_FIELD = "string_plain_fixed";
    private static final String PLAIN_CLUSTERED_FIELD = "string_plain_clustered";
    private static final String PLAIN_RANDOM_FIELD = "string_plain_random";
    private static final String[] COLUMN_FIELDS = {
        "long_dense",
        "long_sparse",
        "string_few_terms",
        PLAIN_VARIABLE_FIELD,
        PLAIN_FIXED_FIELD,
        PLAIN_CLUSTERED_FIELD,
        PLAIN_RANDOM_FIELD };

    /**
     * Writes a segment of every kind of column, and answers the format that wrote it. The sorted plain column is large enough
     * to take several chunks, and writes a skipper over them. The clustered and random plain columns take small chunks, enough
     * of them for the first to keep the bounds of its chunks and for the second to record that it rejected them.
     */
    private static ColumNARDocValuesFormat writeColumns(Directory dir) throws IOException {
        final StringColumnOptions plainWithSkipper = StringColumnOptions.DEFAULT.withPolicies(DictionaryPolicy.NONE, SummaryPolicy.NONE)
            .withPlainSkipIndex(true);
        final StringColumnOptions.Sizes defaults = StringColumnOptions.DEFAULT_SIZES;
        final StringColumnOptions plainWithSmallChunks = StringColumnOptions.DEFAULT.withPolicies(DictionaryPolicy.NONE, SummaryPolicy.NONE)
            .withSizes(
                new StringColumnOptions.Sizes(
                    defaults.valuesPerBlock(),
                    new ChunkBounds(1024, StringColumnOptions.DEFAULT_MAX_VALUES_PER_CHUNK),
                    defaults.escapeChunks(),
                    defaults.packedOrdinalBlockSize(),
                    defaults.compressedOrdinalBlockSize(),
                    defaults.escapeRankBlockSize(),
                    defaults.slotCountsBlockSize(),
                    defaults.lengthBlockSize()
                )
            )
            .withAdaptivePlainSkipIndex(true);
        final ColumNARDocValuesFormat format = new ColumNARDocValuesFormat(
            (fieldName, type) -> NumericPipeline::defaultPipeline,
            field -> field.name.startsWith("string") ? ColumnarFieldType.STRING : ColumnarFieldType.LONG,
            ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
            (fieldName, type) -> switch (fieldName) {
                case PLAIN_VARIABLE_FIELD, PLAIN_FIXED_FIELD -> plainWithSkipper;
                case PLAIN_CLUSTERED_FIELD, PLAIN_RANDOM_FIELD -> plainWithSmallChunks;
                default -> StringColumnOptions.DEFAULT;
            },
            FormatVersion.CURRENT
        );
        final FieldType type = ColumnarTestUtils.columnarBinaryFieldType();
        final BytesRefBuilder builder = new BytesRefBuilder();
        final IndexWriterConfig config = new IndexWriterConfig().setCodec(ColumnarTestUtils.columnarCodec(format))
            .setUseCompoundFile(false);
        long nextSorted = 0;
        try (IndexWriter writer = new IndexWriter(dir, config)) {
            for (int doc = 0; doc < 4000; doc++) {
                final Document document = new Document();
                document.add(
                    new Field("long_dense", BytesRef.deepCopyOf(NumericBinaryPayload.encode(new long[] { randomLong() }, 1, builder)), type)
                );
                // A fixed population, not a random one: a column whose last block holds two values can compress that block differently
                // from the full ones, and then the block offsets are not a fixed stride and a navigation table is written. The columns
                // here hold 4000 and 7200 values, whose last blocks hold 32, and so write none.
                if (doc % 10 != 0) {
                    final long[] values = { randomLong(), randomLong() };
                    document.add(new Field("long_sparse", BytesRef.deepCopyOf(NumericBinaryPayload.encode(values, 2, builder)), type));
                }
                document.add(new Field("string_few_terms", ColumnarTestUtils.stringPayload(randomFrom("head", "torso", "tail")), type));
                // Values of differing lengths, and several in a document, so the column has lengths and slot addressing.
                final List<BytesRef> slots = new ArrayList<>();
                for (int slot = between(1, 3); slot > 0; slot--) {
                    final String padding = "x".repeat(between(40, 240));
                    slots.add(new BytesRef(String.format(Locale.ROOT, "value-%08d-%s", nextSorted++, padding)));
                }
                final BytesRef payload = BytesRef.deepCopyOf(new StringBinaryPayload.Builder().encode(slots));
                document.add(new Field(PLAIN_VARIABLE_FIELD, payload, type));
                // One value of the same length in every document, so the column has no lengths and no slot addressing.
                final BytesRef fixed = ColumnarTestUtils.stringPayload(String.format(Locale.ROOT, "fixed-%08d", doc));
                document.add(new Field(PLAIN_FIXED_FIELD, fixed, type));
                final String clustered = String.format(Locale.ROOT, "clustered-%08d", doc ^ 15);
                document.add(new Field(PLAIN_CLUSTERED_FIELD, ColumnarTestUtils.stringPayload(clustered), type));
                final String random = String.format(Locale.ROOT, "random-%016x", randomLong());
                document.add(new Field(PLAIN_RANDOM_FIELD, ColumnarTestUtils.stringPayload(random), type));
                writer.addDocument(document);
            }
            writer.commit();
        }
        return format;
    }

    private static String segmentSuffix(SegmentReader segment) {
        return ColumnarFormat.NAME
            + "_"
            + segment.getFieldInfos().fieldInfo(COLUMN_FIELDS[0]).getAttribute(PerFieldDocValuesFormat.PER_FIELD_SUFFIX_KEY);
    }

    /**
     * The format's own producer for the segment. A reader gets it wrapped in a per-field reader that does not implement
     * {@link DocValuesDiskUsage}, which the per-field format of the server does.
     */
    private static DocValuesProducer openProducer(Directory dir, SegmentReader segment, ColumNARDocValuesFormat format) throws IOException {
        return format.fieldsProducer(
            new SegmentReadState(dir, segment.getSegmentInfo().info, segment.getFieldInfos(), IOContext.DEFAULT, segmentSuffix(segment))
        );
    }

    /** What a field reports, by the component of the column that it belongs to, with the skipper and the metadata as components. */
    private static final class DiskUsageTotals implements DocValuesDiskUsage.Visitor {
        final Map<String, Long> components = new HashMap<>();

        @Override
        public void docValuesData(String component, long bytes) {
            components.merge(component, bytes, Long::sum);
        }

        @Override
        public void docValuesMetadata(long bytes) {
            components.merge("metadata", bytes, Long::sum);
        }

        @Override
        public void docValuesSkipperData(long bytes) {
            components.merge("skipper", bytes, Long::sum);
        }

        /** The components of the column that hold any bytes. */
        Set<String> written() {
            final Set<String> written = new TreeSet<>();
            components.forEach((component, bytes) -> {
                if (bytes > 0) {
                    written.add(component);
                }
            });
            return written;
        }
    }

    private interface DiskUsageCheck {
        void check(SegmentReader segment, DocValuesDiskUsage diskUsage) throws IOException;
    }

    /** Runs {@code check} against the format's own producer for the segment in {@code dir}, which it closes after. */
    private static void withDiskUsage(Directory dir, ColumNARDocValuesFormat format, DiskUsageCheck check) throws IOException {
        try (DirectoryReader reader = DirectoryReader.open(dir)) {
            assertThat(reader.leaves().size(), equalTo(1));
            final SegmentReader segment = (SegmentReader) reader.leaves().get(0).reader();
            try (DocValuesProducer producer = openProducer(dir, segment, format)) {
                assertThat(producer, instanceOf(DocValuesDiskUsage.class));
                check.check(segment, (DocValuesDiskUsage) producer);
            }
        }
    }

    /** The file that each component of a column is written to. */
    private static final Map<String, String> COMPONENT_FILES = Map.of(
        "data",
        ColumNARDocValuesFormat.DATA_EXTENSION,
        "addressing",
        ColumNARDocValuesFormat.ADDRESSING_EXTENSION,
        "lengths",
        ColumNARDocValuesFormat.LENGTHS_EXTENSION,
        "navigation",
        ColumNARDocValuesFormat.NAVIGATION_EXTENSION,
        "skipper",
        ColumNARDocValuesFormat.SKIP_EXTENSION,
        "metadata",
        ColumNARDocValuesFormat.META_EXTENSION
    );

    /**
     * The components that each column writes, which is also what the fixture is meant to give it: the fixed-width plain column has
     * no lengths and no slot addressing, and the multi-slot one has both. Navigation holds the tables that locate chunks and blocks,
     * and is empty when they locate them by a fixed stride.
     */
    private static final Map<String, Set<String>> EXPECTED_COMPONENTS = Map.of(
        "long_dense",
        Set.of("data", "metadata", "skipper"),
        "long_sparse",
        Set.of("addressing", "data", "metadata", "skipper"),
        "string_few_terms",
        Set.of("data", "metadata", "skipper"),
        PLAIN_VARIABLE_FIELD,
        Set.of("addressing", "data", "lengths", "metadata", "navigation", "skipper"),
        PLAIN_FIXED_FIELD,
        Set.of("data", "metadata", "skipper"),
        PLAIN_CLUSTERED_FIELD,
        Set.of("data", "metadata", "navigation", "skipper"),
        PLAIN_RANDOM_FIELD,
        Set.of("data", "metadata", "navigation")
    );

    /**
     * Every byte of the files is either framing, which no column owns, or part of one column. So each component, summed over
     * the columns, must be exactly its file less the header and the footer, and less the marker that ends the metadata for the
     * metadata. A part that is counted twice or not at all makes the sum differ, and so does one filed under the wrong component,
     * which a total over all the files would not show.
     */
    public void testVisitDiskUsageAccountsForEveryByteOfTheFiles() throws IOException {
        try (Directory dir = newDirectory()) {
            final ColumNARDocValuesFormat format = writeColumns(dir);
            withDiskUsage(dir, format, (segment, diskUsage) -> {
                final Map<String, Long> totals = new HashMap<>();
                for (String field : COLUMN_FIELDS) {
                    final DiskUsageTotals fieldTotals = new DiskUsageTotals();
                    assertTrue(field, diskUsage.visitDiskUsage(segment.getFieldInfos().fieldInfo(field), fieldTotals));
                    assertThat(field, fieldTotals.written(), equalTo(EXPECTED_COMPONENTS.get(field)));
                    fieldTotals.components.forEach((component, bytes) -> totals.merge(component, bytes, Long::sum));
                }

                for (var component : COMPONENT_FILES.entrySet()) {
                    final String extension = component.getValue();
                    final String file = IndexFileNames.segmentFileName(
                        segment.getSegmentInfo().info.name,
                        segmentSuffix(segment),
                        extension
                    );
                    final long framing = CodecUtil.indexHeaderLength(COLUMN_FILE_CODECS.get(extension), segmentSuffix(segment)) + CodecUtil
                        .footerLength();
                    final long endOfMetadataMarker = extension.equals(ColumNARDocValuesFormat.META_EXTENSION) ? Integer.BYTES : 0;
                    assertThat(
                        component.getKey() + " against " + file,
                        totals.get(component.getKey()),
                        equalTo(dir.fileLength(file) - framing - endOfMetadataMarker)
                    );
                }
            });
        }
    }
}
