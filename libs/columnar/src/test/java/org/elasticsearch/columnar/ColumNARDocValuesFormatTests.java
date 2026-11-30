/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar;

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
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.columnar.string.StringColumnOptionsSelector;
import org.elasticsearch.lucene.store.DocValuesDiskUsage;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.Arrays;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;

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

    private static final String[] COLUMN_FILE_EXTENSIONS = {
        ColumNARDocValuesFormat.META_EXTENSION,
        ColumNARDocValuesFormat.DATA_EXTENSION,
        ColumNARDocValuesFormat.SKIP_EXTENSION,
        ColumNARDocValuesFormat.ADDRESSING_EXTENSION,
        ColumNARDocValuesFormat.LENGTHS_EXTENSION,
        ColumNARDocValuesFormat.NAVIGATION_EXTENSION };

    private static final String[] COLUMN_FIELDS = { "long_dense", "long_sparse", "string_few_terms", "string_unique" };

    /** Writes a segment of every kind of column, and answers the format that wrote it. */
    private static ColumNARDocValuesFormat writeColumns(Directory dir, FormatVersion writeVersion) throws IOException {
        final ColumNARDocValuesFormat format = new ColumNARDocValuesFormat(
            (fieldName, type) -> NumericPipeline::defaultPipeline,
            field -> field.name.startsWith("string") ? ColumnarFieldType.STRING : ColumnarFieldType.LONG,
            ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
            StringColumnOptionsSelector.always(StringColumnOptions.DEFAULT),
            writeVersion
        );
        final FieldType type = ColumnarTestUtils.columnarBinaryFieldType();
        final BytesRefBuilder builder = new BytesRefBuilder();
        final IndexWriterConfig config = new IndexWriterConfig().setCodec(ColumnarTestUtils.columnarCodec(format))
            .setUseCompoundFile(false);
        try (IndexWriter writer = new IndexWriter(dir, config)) {
            for (int doc = between(300, 3000); doc > 0; doc--) {
                final Document document = new Document();
                document.add(
                    new Field("long_dense", BytesRef.deepCopyOf(NumericBinaryPayload.encode(new long[] { randomLong() }, 1, builder)), type)
                );
                if (rarely() == false) {
                    final long[] values = { randomLong(), randomLong() };
                    document.add(new Field("long_sparse", BytesRef.deepCopyOf(NumericBinaryPayload.encode(values, 2, builder)), type));
                }
                document.add(new Field("string_few_terms", ColumnarTestUtils.stringPayload(randomFrom("head", "torso", "tail")), type));
                document.add(new Field("string_unique", ColumnarTestUtils.stringPayload(randomAlphaOfLength(30)), type));
                writer.addDocument(document);
            }
            writer.commit();
        }
        return format;
    }

    /**
     * The format's own producer for the segment. A reader gets it wrapped in a per-field reader that does not implement
     * {@link DocValuesDiskUsage}, which the per-field format of the server does.
     */
    private static DocValuesProducer openProducer(Directory dir, SegmentReader segment, ColumNARDocValuesFormat format) throws IOException {
        final String suffix = ColumnarFormat.NAME
            + "_"
            + segment.getFieldInfos().fieldInfo(COLUMN_FIELDS[0]).getAttribute(PerFieldDocValuesFormat.PER_FIELD_SUFFIX_KEY);
        return format.fieldsProducer(
            new SegmentReadState(dir, segment.getSegmentInfo().info, segment.getFieldInfos(), IOContext.DEFAULT, suffix)
        );
    }

    private static final class DiskUsageTotals implements DocValuesDiskUsage.Visitor {
        long attributedBytes;

        @Override
        public void docValuesData(String component, long bytes) {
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
     * Every part of every column the metadata locates is on disk once, so the sizes it reports must add up to the files,
     * apart from the headers and footers that belong to no column.
     */
    public void testVisitDiskUsageAccountsForAllFileBytes() throws IOException {
        try (Directory dir = newDirectory()) {
            final ColumNARDocValuesFormat format = writeColumns(dir, FormatVersion.CURRENT);
            withDiskUsage(dir, format, (segment, diskUsage) -> {
                final DiskUsageTotals totals = new DiskUsageTotals();
                for (String field : COLUMN_FIELDS) {
                    final DiskUsageTotals fieldTotals = new DiskUsageTotals();
                    assertTrue(field, diskUsage.visitDiskUsage(segment.getFieldInfos().fieldInfo(field), fieldTotals));
                    assertThat(field, fieldTotals.attributedBytes, greaterThan(0L));
                    totals.attributedBytes += fieldTotals.attributedBytes;
                }

                long fileBytes = 0;
                for (String file : segment.getSegmentInfo().files()) {
                    if (Arrays.asList(COLUMN_FILE_EXTENSIONS).contains(IndexFileNames.getExtension(file))) {
                        fileBytes += dir.fileLength(file);
                    }
                }
                final long unattributedBytes = fileBytes - totals.attributedBytes;
                assertThat(unattributedBytes, greaterThanOrEqualTo(0L));
                assertThat(unattributedBytes, lessThan(1024L));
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
