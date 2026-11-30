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
import org.elasticsearch.lucene.store.DocValuesDiskUsage;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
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
    private static final String[] COLUMN_FIELDS = {
        "long_dense",
        "long_sparse",
        "string_few_terms",
        PLAIN_VARIABLE_FIELD,
        PLAIN_FIXED_FIELD };

    /**
     * Writes a segment of every kind of column, and answers the format that wrote it. The sorted plain column is large enough
     * to take several chunks, and writes a skipper over them.
     */
    private static ColumNARDocValuesFormat writeColumns(Directory dir, FormatVersion writeVersion) throws IOException {
        final StringColumnOptions plainWithSkipper = StringColumnOptions.DEFAULT.withPolicies(DictionaryPolicy.NONE, SummaryPolicy.NONE)
            .withPlainSkipIndex(true);
        final ColumNARDocValuesFormat format = new ColumNARDocValuesFormat(
            (fieldName, type) -> NumericPipeline::defaultPipeline,
            field -> field.name.startsWith("string") ? ColumnarFieldType.STRING : ColumnarFieldType.LONG,
            ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
            (fieldName, type) -> fieldName.equals(PLAIN_VARIABLE_FIELD) || fieldName.equals(PLAIN_FIXED_FIELD)
                ? plainWithSkipper
                : StringColumnOptions.DEFAULT,
            writeVersion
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
                if (rarely() == false) {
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

    private static final class DiskUsageTotals implements DocValuesDiskUsage.Visitor {
        long attributedBytes;
        long skipperBytes;
        final Map<String, Long> dataComponents = new HashMap<>();

        @Override
        public void docValuesData(String component, long bytes) {
            dataComponents.merge(component, bytes, Long::sum);
            attributedBytes += bytes;
        }

        @Override
        public void docValuesMetadata(long bytes) {
            assertThat(bytes, greaterThan(0L));
            attributedBytes += bytes;
        }

        @Override
        public void docValuesSkipperData(long bytes) {
            attributedBytes += bytes;
            skipperBytes += bytes;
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

    /**
     * Every byte of the files is either framing, which no column owns, or part of one column. So the sizes the metadata
     * reports must be exactly the size of the files less their headers, their footers, and the marker that ends the
     * metadata. Anything that is counted twice, or not at all, makes them differ.
     */
    public void testVisitDiskUsageAccountsForEveryByteOfTheFiles() throws IOException {
        try (Directory dir = newDirectory()) {
            final ColumNARDocValuesFormat format = writeColumns(dir, FormatVersion.CURRENT);
            withDiskUsage(dir, format, (segment, diskUsage) -> {
                final DiskUsageTotals totals = new DiskUsageTotals();
                for (String field : COLUMN_FIELDS) {
                    final DiskUsageTotals fieldTotals = new DiskUsageTotals();
                    assertTrue(field, diskUsage.visitDiskUsage(segment.getFieldInfos().fieldInfo(field), fieldTotals));
                    assertThat(field, fieldTotals.attributedBytes, greaterThan(0L));
                    if (field.equals(PLAIN_VARIABLE_FIELD)) {
                        assertThat("the plain column has a skipper", fieldTotals.skipperBytes, greaterThan(0L));
                        assertThat("the plain column has lengths", fieldTotals.dataComponents.get("lengths"), greaterThan(0L));
                        assertThat("the plain column has slot addressing", fieldTotals.dataComponents.get("addressing"), greaterThan(0L));
                    }
                    if (field.equals(PLAIN_FIXED_FIELD)) {
                        assertThat("the fixed-width column has values", fieldTotals.dataComponents.get("data"), greaterThan(0L));
                        assertThat("the fixed-width column has no lengths", fieldTotals.dataComponents.get("lengths"), equalTo(0L));
                        assertThat(
                            "the fixed-width column has no slot addressing",
                            fieldTotals.dataComponents.get("addressing"),
                            equalTo(0L)
                        );
                    }
                    totals.attributedBytes += fieldTotals.attributedBytes;
                }

                long ownedFileBytes = 0;
                for (String file : segment.getSegmentInfo().files()) {
                    final String codec = COLUMN_FILE_CODECS.get(IndexFileNames.getExtension(file));
                    if (codec != null) {
                        final long framing = CodecUtil.indexHeaderLength(codec, segmentSuffix(segment)) + CodecUtil.footerLength();
                        ownedFileBytes += dir.fileLength(file) - framing;
                    }
                }
                final long endOfMetadataMarker = Integer.BYTES;
                assertEquals(ownedFileBytes - endOfMetadataMarker, totals.attributedBytes);
            });
        }
    }

    /** Metadata written before the lengths were recorded cannot say how much disk a column uses, so no size is reported. */
    public void testVisitDiskUsageIsUnavailableForOlderVersions() throws IOException {
        try (Directory dir = newDirectory()) {
            final ColumNARDocValuesFormat format = writeColumns(dir, FormatVersion.VERSION_SKIP_INDEX_PLAIN);
            withDiskUsage(dir, format, (segment, diskUsage) -> {
                for (String field : COLUMN_FIELDS) {
                    final DiskUsageTotals totals = new DiskUsageTotals();
                    assertFalse(field, diskUsage.visitDiskUsage(segment.getFieldInfos().fieldInfo(field), totals));
                    assertThat(field, totals.attributedBytes, equalTo(0L));
                }
            });
        }
    }
}
