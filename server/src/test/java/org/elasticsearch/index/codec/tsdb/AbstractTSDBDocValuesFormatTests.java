/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.tsdb;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.DocValuesSkipIndexType;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.LogByteSizeMergePolicy;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.DocValuesRangeIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSortField;
import org.apache.lucene.search.SortedSetSortField;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.BaseDocValuesFormatTestCase;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.IOFunction;
import org.apache.lucene.util.PrintStreamInfoStream;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.common.Randomness;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.logging.LogConfigurator;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.index.codec.bwc.Elasticsearch900Lucene101Codec;
import org.elasticsearch.index.codec.tsdb.AbstractTSDBDocValuesProducer.BaseDenseNumericValues;
import org.elasticsearch.index.codec.tsdb.AbstractTSDBDocValuesProducer.BaseSortedDocValues;
import org.elasticsearch.index.codec.tsdb.AbstractTSDBDocValuesProducer.TSDBBinaryDocValues;
import org.elasticsearch.index.mapper.BinaryFieldMapper.CustomBinaryDocValuesField;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.BlockLoader.OptionalColumnAtATimeReader;
import org.elasticsearch.index.mapper.TestBlock;
import org.elasticsearch.index.mapper.blockloader.docvalues.CustomBinaryDocValuesReader;
import org.elasticsearch.lucene.store.DocValuesDiskUsage;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.junit.runner.ESRandomizedRunner;
import org.junit.runner.RunWith;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static org.elasticsearch.test.ESTestCase.between;
import static org.elasticsearch.test.ESTestCase.randomAlphaOfLength;
import static org.elasticsearch.test.ESTestCase.randomAlphaOfLengthBetween;
import static org.elasticsearch.test.ESTestCase.randomBoolean;
import static org.elasticsearch.test.ESTestCase.randomByteArrayOfLength;
import static org.elasticsearch.test.ESTestCase.randomFrom;
import static org.elasticsearch.test.ESTestCase.randomIntBetween;
import static org.elasticsearch.test.ESTestCase.randomLong;
import static org.elasticsearch.test.ESTestCase.randomLongBetween;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;

/**
 * Shared test suite for TSDB doc values formats. Tests all five doc value types (numeric,
 * sorted-numeric, sorted, sorted-set, binary), merge correctness (dense, sparse, mixed),
 * block loader column-at-a-time reading, length/contains iterators, and doc ID run encoding.
 *
 * <p>Subclasses provide codec configuration by overriding {@link #getCodec()}. This gives
 * full test coverage (~160+ inherited Lucene tests plus ~30 TSDB-specific tests) with a
 * single subclass per codec version.
 *
 * <p>Example:
 * <pre>{@code
 * public class ES94TSDBDocValuesFormatTests extends AbstractTSDBDocValuesFormatTests {
 *     private final Codec codec = ... // ES94 codec setup
 *
 *     @Override
 *     protected Codec getCodec() { return codec; }
 * }
 * }</pre>
 */
@LuceneTestCase.SuppressReproduceLine
@RunWith(ESRandomizedRunner.class)
public abstract class AbstractTSDBDocValuesFormatTests extends BaseDocValuesFormatTestCase {

    protected static final String TIMESTAMP_FIELD = "@timestamp";
    protected static final String HOSTNAME_FIELD = "host.name";
    protected static final long BASE_TIMESTAMP = 1704067200000L;

    protected static final int BINARY_DV_BLOCK_BYTES_THRESHOLD_DEFAULT = 128 * 1024;
    protected static final int BINARY_DV_BLOCK_COUNT_THRESHOLD_DEFAULT = 1024;

    /**
     * Returns a codec guaranteed to have optimized merge enabled. Used by
     * {@code testForceMergeWithOversizedBinaryValues} so the verbatim-copy assertion always fires.
     * Subclasses whose main codec randomizes this flag must override to return a codec with the flag
     * forced on.
     */
    protected Codec getCodecWithOptimizedMerge() {
        return getCodec();
    }

    static {
        LogConfigurator.configureESLogging();
    }

    protected IndexWriterConfig getTimeSeriesIndexWriterConfig(String hostnameField, String timestampField) {
        return getTimeSeriesIndexWriterConfig(hostnameField, false, timestampField, getCodec());
    }

    protected IndexWriterConfig getTimeSeriesIndexWriterConfig(String hostnameField, String timestampField, Codec codec) {
        return getTimeSeriesIndexWriterConfig(hostnameField, false, timestampField, codec);
    }

    protected IndexWriterConfig getTimeSeriesIndexWriterConfig(String hostnameField, boolean multiValued, String timestampField) {
        return getTimeSeriesIndexWriterConfig(hostnameField, multiValued, timestampField, getCodec());
    }

    protected IndexWriterConfig getTimeSeriesIndexWriterConfig(
        String hostnameField,
        boolean multiValued,
        String timestampField,
        Codec codec
    ) {
        var config = new IndexWriterConfig();
        if (hostnameField != null) {
            config.setIndexSort(
                new Sort(
                    multiValued ? new SortedSetSortField(hostnameField, false) : new SortField(hostnameField, SortField.Type.STRING, false),
                    new SortedNumericSortField(timestampField, SortField.Type.LONG, true)
                )
            );
        } else {
            config.setIndexSort(new Sort(new SortedNumericSortField(timestampField, SortField.Type.LONG, true)));
        }
        config.setLeafSorter(DataStream.TIMESERIES_LEAF_READERS_SORTER);
        config.setMergePolicy(new LogByteSizeMergePolicy());
        config.setCodec(codec);
        return config;
    }

    protected static TSDBBinaryDocValues getTSDBBinaryValues(LeafReader leafReader, String field) throws IOException {
        return (TSDBBinaryDocValues) leafReader.getBinaryDocValues(field);
    }

    protected static BaseDenseNumericValues getBaseDenseNumericValues(LeafReader leafReader, String field) throws IOException {
        return (BaseDenseNumericValues) DocValues.unwrapSingleton(leafReader.getSortedNumericDocValues(field));
    }

    protected static BaseSortedDocValues getBaseSortedDocValues(LeafReader leafReader, String field) throws IOException {
        var sortedDocValues = leafReader.getSortedDocValues(field);
        if (sortedDocValues == null) {
            sortedDocValues = DocValues.unwrapSingleton(leafReader.getSortedSetDocValues(field));
        }
        return (BaseSortedDocValues) sortedDocValues;
    }

    private static final class DiskUsageTotals implements DocValuesDiskUsage.Visitor {
        final Map<String, Long> dataComponents = new HashMap<>();
        long dataBytes;
        long metadataBytes;
        long skipperBytes;

        @Override
        public void docValuesData(String component, long bytes) {
            dataComponents.merge(component, bytes, Long::sum);
            dataBytes += bytes;
        }

        @Override
        public void docValuesMetadata(long bytes) {
            assertThat(bytes, greaterThan(0L));
            metadataBytes += bytes;
        }

        @Override
        public void docValuesSkipperData(long bytes) {
            skipperBytes += bytes;
        }
    }

    private static long segmentFileBytes(Directory dir, SegmentReader segmentReader, String extension) throws IOException {
        long bytes = 0;
        for (String file : segmentReader.getSegmentInfo().files()) {
            if (extension.equals(IndexFileNames.getExtension(file))) {
                bytes += dir.fileLength(file);
            }
        }
        return bytes;
    }

    /**
     * Bounds the bytes of a file that belong to no field: its header, its footer and any end marker. The skipper
     * and data totals are checked against their own files so that swapping the two cannot go unnoticed.
     */
    private static final long MAX_UNATTRIBUTED_BYTES = 512;

    private static void assertAccountsForAllFileBytes(Directory dir, SegmentReader segmentReader, DiskUsageTotals totals)
        throws IOException {
        final long dataAndMetadataFileBytes = segmentFileBytes(dir, segmentReader, "dvd") + segmentFileBytes(dir, segmentReader, "dvm");
        final long dataAndMetadataBytes = totals.dataBytes + totals.metadataBytes;
        assertThat(dataAndMetadataFileBytes - dataAndMetadataBytes, greaterThanOrEqualTo(0L));
        assertThat(dataAndMetadataFileBytes - dataAndMetadataBytes, lessThan(MAX_UNATTRIBUTED_BYTES));

        final long skipperFileBytes = segmentFileBytes(dir, segmentReader, "dvs");
        assertThat(skipperFileBytes - totals.skipperBytes, greaterThanOrEqualTo(0L));
        assertThat(skipperFileBytes - totals.skipperBytes, lessThan(MAX_UNATTRIBUTED_BYTES));
    }

    /**
     * The sizes reported from the metadata must account for every byte of the doc values files, apart from the
     * headers, footers and end markers that do not belong to any field.
     */
    public void testVisitDiskUsageAccountsForAllFileBytes() throws Exception {
        final int numDocs = randomIntBetween(200, 2000);
        try (Directory dir = newDirectory()) {
            IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodec()).setUseCompoundFile(false);
            try (IndexWriter writer = new IndexWriter(dir, config)) {
                for (int i = 0; i < numDocs; i++) {
                    Document doc = new Document();
                    doc.add(NumericDocValuesField.indexedField("numeric", randomLong()));
                    doc.add(SortedNumericDocValuesField.indexedField("sorted_numeric", i));
                    doc.add(SortedNumericDocValuesField.indexedField("sorted_numeric", randomLong()));
                    doc.add(new BinaryDocValuesField("binary", new BytesRef(randomAlphaOfLengthBetween(0, 50))));
                    doc.add(SortedDocValuesField.indexedField("sorted", new BytesRef(randomAlphaOfLength(3))));
                    doc.add(SortedSetDocValuesField.indexedField("sorted_set", new BytesRef(randomAlphaOfLength(3))));
                    doc.add(SortedSetDocValuesField.indexedField("sorted_set", new BytesRef(randomAlphaOfLength(3))));
                    writer.addDocument(doc);
                }
                writer.commit();
            }
            assertVisitDiskUsageAccountsForAllFileBytes(dir);
        }
    }

    /**
     * Checks that the single segment of {@code dir}, written without compound files, reports data bytes for every
     * field and that the reported sizes account for every byte of its doc values files.
     */
    protected static void assertVisitDiskUsageAccountsForAllFileBytes(Directory dir) throws IOException {
        try (DirectoryReader reader = DirectoryReader.open(dir)) {
            assertThat(reader.leaves().size(), equalTo(1));
            final SegmentReader segmentReader = (SegmentReader) reader.leaves().get(0).reader();
            assertThat(segmentReader.getDocValuesReader(), instanceOf(DocValuesDiskUsage.class));
            final var diskUsage = (DocValuesDiskUsage) segmentReader.getDocValuesReader();

            final DiskUsageTotals totals = new DiskUsageTotals();
            for (FieldInfo field : segmentReader.getFieldInfos()) {
                final DiskUsageTotals fieldTotals = new DiskUsageTotals();
                assertTrue(field.name, diskUsage.visitDiskUsage(field, fieldTotals));
                assertThat(field.name, fieldTotals.dataBytes, greaterThan(0L));
                if (field.docValuesSkipIndexType() == DocValuesSkipIndexType.NONE) {
                    assertThat(field.name, fieldTotals.skipperBytes, equalTo(0L));
                } else {
                    assertThat(field.name, fieldTotals.skipperBytes, greaterThan(0L));
                }
                totals.dataBytes += fieldTotals.dataBytes;
                totals.metadataBytes += fieldTotals.metadataBytes;
                totals.skipperBytes += fieldTotals.skipperBytes;
            }
            assertAccountsForAllFileBytes(dir, segmentReader, totals);
        }
    }

    /**
     * A codec whose format parameters are fixed, so that two of them differ in nothing but whether prefix partitions are
     * written.
     */
    protected abstract Codec getCodecWithPrefixPartitions(boolean writePrefixPartitions);

    /**
     * The partition table of a prefix-partitioned primary sort field is data of that field. Writing the same documents
     * with and without partitions must differ in the data file by exactly the bytes reported for the partitions.
     */
    public void testVisitDiskUsageReportsExactPrefixPartitionBytes() throws Exception {
        final int numDocs = randomIntBetween(200, 2000);
        final List<BytesRef> terms = new ArrayList<>(numDocs);
        for (int i = 0; i < numDocs; i++) {
            final byte[] term = randomByteArrayOfLength(4);
            term[0] = (byte) randomIntBetween(0, 8);
            terms.add(new BytesRef(term));
        }

        long dataFileBytesWithoutPartitions = 0;
        for (boolean writePartitions : new boolean[] { false, true }) {
            try (Directory dir = newDirectory()) {
                IndexWriterConfig config = new IndexWriterConfig().setCodec(getCodecWithPrefixPartitions(writePartitions))
                    .setUseCompoundFile(false)
                    .setIndexSort(new Sort(new SortField("first", SortField.Type.STRING)));
                try (IndexWriter writer = new IndexWriter(dir, config)) {
                    for (BytesRef term : terms) {
                        Document doc = new Document();
                        doc.add(new SortedDocValuesField("first", term));
                        writer.addDocument(doc);
                    }
                    writer.commit();
                }
                try (DirectoryReader reader = DirectoryReader.open(dir)) {
                    assertThat(reader.leaves().size(), equalTo(1));
                    final SegmentReader segmentReader = (SegmentReader) reader.leaves().get(0).reader();
                    final var sortedValues = segmentReader.getSortedDocValues("first");
                    assertThat(sortedValues, instanceOf(PartitionedDocValues.class));
                    assertThat(((PartitionedDocValues) sortedValues).prefixPartitionBits() > 0, equalTo(writePartitions));

                    final DiskUsageTotals totals = new DiskUsageTotals();
                    final var diskUsage = (DocValuesDiskUsage) segmentReader.getDocValuesReader();
                    assertTrue(diskUsage.visitDiskUsage(segmentReader.getFieldInfos().fieldInfo("first"), totals));
                    assertAccountsForAllFileBytes(dir, segmentReader, totals);

                    final long dataFileBytes = segmentFileBytes(dir, segmentReader, "dvd");
                    if (writePartitions) {
                        assertThat(totals.dataComponents.get("partitions"), greaterThan(0L));
                        assertThat(totals.dataComponents.get("partitions"), equalTo(dataFileBytes - dataFileBytesWithoutPartitions));
                    } else {
                        assertFalse(totals.dataComponents.containsKey("partitions"));
                        dataFileBytesWithoutPartitions = dataFileBytes;
                    }
                }
            }
        }
    }

    public void testBlockWiseBinary() throws Exception {
        boolean sparse = randomBoolean();
        int numBlocksBound = 10;
        int numNonNullValues = randomIntBetween(1, numBlocksBound * BINARY_DV_BLOCK_COUNT_THRESHOLD_DEFAULT);

        List<String> binaryValues = new ArrayList<>();
        int numNonNull = 0;
        while (numNonNull < numNonNullValues) {
            if (sparse && randomBoolean()) {
                binaryValues.add(null);
            } else {
                final String value = randomAlphaOfLengthBetween(0, 50);
                binaryValues.add(value);
                numNonNull++;
            }
        }

        assertBinaryValues(binaryValues);
    }

    public void testBlockWiseBinarySmallValues() throws Exception {
        boolean sparse = randomBoolean();
        int numBlocksBound = 5;
        int numNonNullValues = randomIntBetween(1, numBlocksBound * BINARY_DV_BLOCK_COUNT_THRESHOLD_DEFAULT);

        List<String> binaryValues = new ArrayList<>();
        int numNonNull = 0;
        while (numNonNull < numNonNullValues) {
            if (sparse && randomBoolean()) {
                binaryValues.add(null);
            } else {
                final String value = randomAlphaOfLengthBetween(0, 2);
                binaryValues.add(value);
                numNonNull++;
            }
        }

        assertBinaryValues(binaryValues);
    }

    public void testBlockWiseBinaryWithEmptySequences() throws Exception {
        List<String> binaryValues = new ArrayList<>();
        int numSequences = 10;
        for (int i = 0; i < numSequences; i++) {
            int numInSequence = randomIntBetween(1, 3 * BINARY_DV_BLOCK_COUNT_THRESHOLD_DEFAULT);
            boolean emptySequence = randomBoolean();
            for (int j = 0; j < numInSequence; j++) {
                binaryValues.add(emptySequence ? "" : randomAlphaOfLengthBetween(0, 5));
            }
        }
        assertBinaryValues(binaryValues);
    }

    public void testBlockWiseBinaryLargeValues() throws Exception {
        boolean sparse = randomBoolean();
        int numBlocksBound = 5;
        int binaryDataSize = randomIntBetween(1, numBlocksBound * BINARY_DV_BLOCK_BYTES_THRESHOLD_DEFAULT);
        List<String> binaryValues = new ArrayList<>();
        int totalSize = 0;
        while (totalSize < binaryDataSize) {
            if (sparse && randomBoolean()) {
                binaryValues.add(null);
            } else {
                final String value = randomAlphaOfLengthBetween(
                    BINARY_DV_BLOCK_BYTES_THRESHOLD_DEFAULT / 2,
                    2 * BINARY_DV_BLOCK_BYTES_THRESHOLD_DEFAULT
                );
                binaryValues.add(value);
                totalSize += value.length();
            }
        }

        assertBinaryValues(binaryValues);
    }

    void assertBinaryValues(List<String> binaryValues) throws Exception {
        assert binaryValues.isEmpty() == false : "binaryValues must be non-empty";
        String timestampField = TIMESTAMP_FIELD;
        String hostnameField = HOSTNAME_FIELD;
        String binaryField = "binary_field";
        var config = getTimeSeriesIndexWriterConfig(hostnameField, timestampField);
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {

            int numDocs = binaryValues.size();
            for (int i = 0; i < numDocs; i++) {
                var d = new Document();
                long timestamp = BASE_TIMESTAMP + (1000L * i);
                d.add(new SortedDocValuesField(hostnameField, new BytesRef("host-1")));
                d.add(new SortedNumericDocValuesField(timestampField, timestamp));

                String binaryValue = binaryValues.get(i);
                if (binaryValue != null) {
                    d.add(new BinaryDocValuesField(binaryField, new BytesRef(binaryValue)));
                }

                iw.addDocument(d);
                if (i % 100 == 0) {
                    iw.commit();
                }
            }
            iw.commit();
            iw.forceMerge(1);

            try (var reader = DirectoryReader.open(iw)) {
                assertEquals(1, reader.leaves().size());
                assertEquals(numDocs, reader.maxDoc());
                var leaf = reader.leaves().getFirst().reader();
                var binaryDV = leaf.getBinaryDocValues(binaryField);
                assertNotNull(binaryDV);
                long bytesToCharge = ((TSDBBinaryDocValues) binaryDV).bytesToCharge();
                for (int i = 0; i < numDocs; i++) {
                    String expected = binaryValues.removeLast();
                    if (expected == null) {
                        assertFalse(binaryDV.advanceExact(i));
                    } else {
                        assertTrue(binaryDV.advanceExact(i));
                        BytesRef value = binaryDV.binaryValue();
                        assertEquals(expected, value.utf8ToString());
                        if (bytesToCharge > 0) {
                            // A compressed field reports the size of the buffer it decodes blocks into. The value is a view of that
                            // buffer, and callers account for it in their breaker before any read, so it must cover the buffer.
                            assertThat(bytesToCharge, greaterThanOrEqualTo((long) value.bytes.length));
                        }
                    }
                }
            }
        }
    }

    private enum NumericShape {
        /** {@code NumericDocValuesField}: always written through a singleton wrapper. */
        NUMERIC,
        /** {@code SortedNumericDocValuesField} with exactly one value in every document that has the field. */
        SORTED_NUMERIC_SINGLE,
        /** {@code SortedNumericDocValuesField} with one or more values per document, and at least one document with several. */
        SORTED_NUMERIC_MULTI
    }

    /**
     * The numeric writer walks single-valued fields directly and multi-valued fields through the sorted-numeric API. Both
     * paths build the skip index and encode the blocks, so check that for each shape, dense and sparse, flushed and merged,
     * the values read back, and every skip index interval, match what was indexed.
     */
    public void testNumericValuesAndSkipIndex() throws Exception {
        for (NumericShape shape : NumericShape.values()) {
            for (boolean sparse : new boolean[] { false, true }) {
                for (boolean merge : new boolean[] { false, true }) {
                    doTestNumericValuesAndSkipIndex(shape, sparse, merge);
                }
            }
        }
    }

    private void doTestNumericValuesAndSkipIndex(NumericShape shape, boolean sparse, boolean merge) throws Exception {
        final String field = "value";
        final int numDocs = randomIntBetween(1, 3 * 4096);
        // Indexed by the position the document was added at; null when the document has no value.
        final long[][] expectedByPosition = new long[numDocs][];
        int docsWithValue = 0;
        var config = getTimeSeriesIndexWriterConfig(null, TIMESTAMP_FIELD);
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {
            for (int i = 0; i < numDocs; i++) {
                var d = new Document();
                d.add(SortedNumericDocValuesField.indexedField(TIMESTAMP_FIELD, BASE_TIMESTAMP + 1000L * i));
                if (i == 0 || sparse == false || randomIntBetween(0, 3) != 0) {
                    final int count = switch (shape) {
                        case NUMERIC, SORTED_NUMERIC_SINGLE -> 1;
                        case SORTED_NUMERIC_MULTI -> docsWithValue == 0 ? 2 : randomIntBetween(1, 4);
                    };
                    final long[] values = new long[count];
                    for (int j = 0; j < count; j++) {
                        values[j] = randomLong();
                    }
                    Arrays.sort(values);
                    for (long v : values) {
                        switch (shape) {
                            case NUMERIC -> d.add(NumericDocValuesField.indexedField(field, v));
                            case SORTED_NUMERIC_SINGLE, SORTED_NUMERIC_MULTI -> d.add(SortedNumericDocValuesField.indexedField(field, v));
                        }
                    }
                    expectedByPosition[i] = values;
                    docsWithValue++;
                }
                iw.addDocument(d);
                // Several segments, so that the merge below has something to merge.
                if (merge && i % 1000 == 999) {
                    iw.commit();
                }
            }
            if (merge) {
                iw.forceMerge(1);
            }

            try (var reader = DirectoryReader.open(iw)) {
                var leaf = getOnlyLeafReader(reader);
                assertEquals(numDocs, leaf.maxDoc());

                // The index is sorted on the timestamp, so map each document back to the position it was added at.
                final long[][] expectedByDocId = new long[numDocs][];
                var timestamps = DocValues.unwrapSingleton(leaf.getSortedNumericDocValues(TIMESTAMP_FIELD));
                // Reads a NUMERIC field as sorted-numeric too, so that every shape is checked the same way.
                var dv = DocValues.getSortedNumeric(leaf, field);
                for (int doc = timestamps.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = timestamps.nextDoc()) {
                    final int position = Math.toIntExact((timestamps.longValue() - BASE_TIMESTAMP) / 1000L);
                    final long[] indexedValues = expectedByPosition[position];
                    expectedByDocId[doc] = indexedValues;
                    if (indexedValues == null) {
                        assertFalse(dv.advanceExact(doc));
                    } else {
                        assertTrue(dv.advanceExact(doc));
                        assertEquals(indexedValues.length, dv.docValueCount());
                        for (long v : indexedValues) {
                            assertEquals(v, dv.nextValue());
                        }
                    }
                }

                var skipper = leaf.getDocValuesSkipper(field);
                assertNotNull(skipper);
                assertSkipIntervals(skipper, expectedByDocId, docsWithValue);
            }
        }
    }

    /** Checks the global statistics, and each level-0 interval, of a skip index against the values per document. */
    private static void assertSkipIntervals(DocValuesSkipper skipper, long[][] expectedByDocId, int docsWithValue) throws IOException {
        assertEquals(docsWithValue, skipper.docCount());
        assertEquals(minValue(expectedByDocId, 0, expectedByDocId.length - 1), skipper.minValue());
        assertEquals(maxValue(expectedByDocId, 0, expectedByDocId.length - 1), skipper.maxValue());
        int covered = 0;
        for (skipper.advance(0); skipper.minDocID(0) != DocIdSetIterator.NO_MORE_DOCS; skipper.advance(skipper.maxDocID(0) + 1)) {
            final int from = skipper.minDocID(0);
            final int to = skipper.maxDocID(0);
            assertEquals(minValue(expectedByDocId, from, to), skipper.minValue(0));
            assertEquals(maxValue(expectedByDocId, from, to), skipper.maxValue(0));
            int docs = 0;
            for (int doc = from; doc <= to; doc++) {
                docs += expectedByDocId[doc] != null ? 1 : 0;
            }
            assertEquals(docs, skipper.docCount(0));
            covered += docs;
        }
        assertEquals(docsWithValue, covered);
    }

    private static long minValue(long[][] expectedByDocId, int from, int to) {
        long min = Long.MAX_VALUE;
        for (int doc = from; doc <= to; doc++) {
            if (expectedByDocId[doc] != null) {
                min = Math.min(min, expectedByDocId[doc][0]); // sorted ascending
            }
        }
        return min;
    }

    private static long maxValue(long[][] expectedByDocId, int from, int to) {
        long max = Long.MIN_VALUE;
        for (int doc = from; doc <= to; doc++) {
            if (expectedByDocId[doc] != null) {
                max = Math.max(max, expectedByDocId[doc][expectedByDocId[doc].length - 1]);
            }
        }
        return max;
    }

    public void testForceMergeDenseCase() throws Exception {
        String timestampField = TIMESTAMP_FIELD;
        String hostnameField = HOSTNAME_FIELD;
        long lowerBound = BASE_TIMESTAMP;

        var config = getTimeSeriesIndexWriterConfig(hostnameField, timestampField);
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {
            long counter1 = 0;
            long counter2 = 10_000_000;
            long[] gauge1Values = new long[] { 2, 4, 6, 8, 10, 12, 14, 16 };
            long[] gauge2Values = new long[] { -2, -4, -6, -8, -10, -12, -14, -16 };
            String[] tags = new String[] { "tag_1", "tag_2", "tag_3", "tag_4", "tag_5", "tag_6", "tag_7", "tag_8" };

            int numDocs = 256 + random().nextInt(1024);
            int numHosts = numDocs / 20;

            for (int i = 0; i < numDocs; i++) {
                var d = new Document();

                int batchIndex = i / numHosts;
                String hostName = String.format(Locale.ROOT, "host-%03d", batchIndex);
                long timestamp = lowerBound + (1000L * i);

                d.add(new SortedDocValuesField(hostnameField, new BytesRef(hostName)));
                // Index sorting doesn't work with NumericDocValuesField:
                d.add(new SortedNumericDocValuesField(timestampField, timestamp));
                d.add(new NumericDocValuesField("counter_1", counter1++));
                d.add(new SortedNumericDocValuesField("counter_2", counter2++));
                d.add(new SortedNumericDocValuesField("gauge_1", gauge1Values[i % gauge1Values.length]));

                int numGauge2 = 1 + random().nextInt(8);
                for (int j = 0; j < numGauge2; j++) {
                    d.add(new SortedNumericDocValuesField("gauge_2", gauge2Values[(i + j) % gauge2Values.length]));
                }

                int numTags = 1 + random().nextInt(8);
                for (int j = 0; j < numTags; j++) {
                    d.add(new SortedSetDocValuesField("tags", new BytesRef(tags[(i + j) % tags.length])));
                }

                d.add(new BinaryDocValuesField("tags_as_bytes", new BytesRef(tags[i % tags.length])));

                iw.addDocument(d);
                if (i % 100 == 0) {
                    iw.commit();
                }
            }
            iw.commit();

            iw.forceMerge(1);

            // For asserting using binary search later on:
            Arrays.sort(gauge2Values);

            try (var reader = DirectoryReader.open(iw)) {
                assertEquals(1, reader.leaves().size());
                assertEquals(numDocs, reader.maxDoc());
                var leaf = reader.leaves().getFirst().reader();
                var hostNameDV = leaf.getSortedDocValues(hostnameField);
                assertNotNull(hostNameDV);
                var timestampDV = DocValues.unwrapSingleton(leaf.getSortedNumericDocValues(timestampField));
                assertNotNull(timestampDV);
                var counterOneDV = leaf.getNumericDocValues("counter_1");
                assertNotNull(counterOneDV);
                var counterTwoDV = leaf.getSortedNumericDocValues("counter_2");
                assertNotNull(counterTwoDV);
                var gaugeOneDV = leaf.getSortedNumericDocValues("gauge_1");
                assertNotNull(gaugeOneDV);
                var gaugeTwoDV = leaf.getSortedNumericDocValues("gauge_2");
                assertNotNull(gaugeTwoDV);
                var tagsDV = leaf.getSortedSetDocValues("tags");
                assertNotNull(tagsDV);
                var tagBytesDV = leaf.getBinaryDocValues("tags_as_bytes");
                assertNotNull(tagBytesDV);
                for (int i = 0; i < numDocs; i++) {
                    assertEquals(i, hostNameDV.nextDoc());
                    int batchIndex = i / numHosts;
                    assertEquals(batchIndex, hostNameDV.ordValue());
                    String expectedHostName = String.format(Locale.ROOT, "host-%03d", batchIndex);
                    assertEquals(expectedHostName, hostNameDV.lookupOrd(hostNameDV.ordValue()).utf8ToString());

                    assertEquals(i, timestampDV.nextDoc());
                    long timestamp = timestampDV.longValue();
                    long upperBound = lowerBound + (1000L * numDocs);
                    assertTrue(
                        "unexpected timestamp [" + timestamp + "], expected between [" + lowerBound + "] and [" + upperBound + "]",
                        timestamp >= lowerBound && timestamp < upperBound
                    );

                    assertEquals(i, counterOneDV.nextDoc());
                    long counterOneValue = counterOneDV.longValue();
                    assertTrue("unexpected counter [" + counterOneValue + "]", counterOneValue >= 0 && counterOneValue < counter1);

                    assertEquals(i, counterTwoDV.nextDoc());
                    assertEquals(1, counterTwoDV.docValueCount());
                    long counterTwoValue = counterTwoDV.nextValue();
                    assertTrue("unexpected counter [" + counterTwoValue + "]", counterTwoValue > 0 && counterTwoValue <= counter2);

                    assertEquals(i, gaugeOneDV.nextDoc());
                    assertEquals(1, gaugeOneDV.docValueCount());
                    long gaugeOneValue = gaugeOneDV.nextValue();
                    assertTrue("unexpected gauge [" + gaugeOneValue + "]", Arrays.binarySearch(gauge1Values, gaugeOneValue) >= 0);

                    assertEquals(i, gaugeTwoDV.nextDoc());
                    for (int j = 0; j < gaugeTwoDV.docValueCount(); j++) {
                        long gaugeTwoValue = gaugeTwoDV.nextValue();
                        assertTrue("unexpected gauge [" + gaugeTwoValue + "]", Arrays.binarySearch(gauge2Values, gaugeTwoValue) >= 0);
                    }

                    assertEquals(i, tagsDV.nextDoc());
                    for (int j = 0; j < tagsDV.docValueCount(); j++) {
                        long ordinal = tagsDV.nextOrd();
                        String actualTag = tagsDV.lookupOrd(ordinal).utf8ToString();
                        assertTrue("unexpected tag [" + actualTag + "]", Arrays.binarySearch(tags, actualTag) >= 0);
                    }

                    assertEquals(i, tagBytesDV.nextDoc());
                    BytesRef tagBytesValue = tagBytesDV.binaryValue();
                    assertTrue("unexpected bytes " + tagBytesValue, Arrays.binarySearch(tags, tagBytesValue.utf8ToString()) >= 0);
                }
            }
        }
    }

    public void testTwoSegmentsTwoDifferentFields() throws Exception {
        String timestampField = TIMESTAMP_FIELD;
        String hostnameField = HOSTNAME_FIELD;
        long timestamp = BASE_TIMESTAMP;
        var config = getTimeSeriesIndexWriterConfig(hostnameField, timestampField);
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {
            long counter1 = 0;
            long counter2 = 10_000_000;

            {
                var d = new Document();
                d.add(new SortedDocValuesField(hostnameField, new BytesRef("host-001")));
                d.add(new SortedNumericDocValuesField(timestampField, timestamp - 1));
                d.add(new NumericDocValuesField("counter_1", counter1));
                d.add(new SortedNumericDocValuesField("gauge_1", 2));
                d.add(new BinaryDocValuesField("binary_1", new BytesRef("foo")));
                iw.addDocument(d);
                iw.commit();
            }
            {
                var d = new Document();
                d.add(new SortedDocValuesField(hostnameField, new BytesRef("host-001")));
                d.add(new SortedNumericDocValuesField(timestampField, timestamp));
                d.add(new SortedNumericDocValuesField("counter_2", counter2));
                d.add(new SortedNumericDocValuesField("gauge_2", -2));
                d.add(new BinaryDocValuesField("binary_2", new BytesRef("bar")));
                iw.addDocument(d);
                iw.commit();
            }

            iw.forceMerge(1);

            try (var reader = DirectoryReader.open(iw)) {
                assertEquals(1, reader.leaves().size());
                assertEquals(2, reader.maxDoc());
                var leaf = reader.leaves().getFirst().reader();
                var hostNameDV = leaf.getSortedDocValues(hostnameField);
                assertNotNull(hostNameDV);
                var timestampDV = DocValues.unwrapSingleton(leaf.getSortedNumericDocValues(timestampField));
                assertNotNull(timestampDV);
                var counterOneDV = leaf.getNumericDocValues("counter_1");
                assertNotNull(counterOneDV);
                var counterTwoDV = leaf.getSortedNumericDocValues("counter_2");
                assertNotNull(counterTwoDV);
                var gaugeOneDV = leaf.getSortedNumericDocValues("gauge_1");
                assertNotNull(gaugeOneDV);
                var gaugeTwoDV = leaf.getSortedNumericDocValues("gauge_2");
                assertNotNull(gaugeTwoDV);
                var binaryOneDV = leaf.getBinaryDocValues("binary_1");
                assertNotNull(binaryOneDV);
                var binaryTwoDv = leaf.getBinaryDocValues("binary_2");
                assertNotNull(binaryTwoDv);
                for (int i = 0; i < 2; i++) {
                    assertEquals(i, hostNameDV.nextDoc());
                    assertEquals("host-001", hostNameDV.lookupOrd(hostNameDV.ordValue()).utf8ToString());

                    assertEquals(i, timestampDV.nextDoc());
                    long actualTimestamp = timestampDV.longValue();
                    assertTrue(actualTimestamp == timestamp || actualTimestamp == timestamp - 1);

                    if (counterOneDV.advanceExact(i)) {
                        long counterOneValue = counterOneDV.longValue();
                        assertEquals(counter1, counterOneValue);
                    }

                    if (counterTwoDV.advanceExact(i)) {
                        assertEquals(1, counterTwoDV.docValueCount());
                        long counterTwoValue = counterTwoDV.nextValue();
                        assertEquals(counter2, counterTwoValue);
                    }

                    if (gaugeOneDV.advanceExact(i)) {
                        assertEquals(1, gaugeOneDV.docValueCount());
                        long gaugeOneValue = gaugeOneDV.nextValue();
                        assertEquals(2, gaugeOneValue);
                    }

                    if (gaugeTwoDV.advanceExact(i)) {
                        assertEquals(1, gaugeTwoDV.docValueCount());
                        long gaugeTwoValue = gaugeTwoDV.nextValue();
                        assertEquals(-2, gaugeTwoValue);
                    }

                    if (binaryOneDV.advanceExact(i)) {
                        BytesRef binaryOneValue = binaryOneDV.binaryValue();
                        assertEquals(new BytesRef("foo"), binaryOneValue);
                    }

                    if (binaryTwoDv.advanceExact(i)) {
                        BytesRef binaryTwoValue = binaryTwoDv.binaryValue();
                        assertEquals(new BytesRef("bar"), binaryTwoValue);
                    }
                }
            }
        }
    }

    public void testForceMergeSparseCase() throws Exception {
        String timestampField = TIMESTAMP_FIELD;
        String hostnameField = HOSTNAME_FIELD;
        long lowerBound = BASE_TIMESTAMP;

        var config = getTimeSeriesIndexWriterConfig(hostnameField, timestampField);
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {
            long counter1 = 0;
            long counter2 = 10_000_000;
            long[] gauge1Values = new long[] { 2, 4, 6, 8, 10, 12, 14, 16 };
            long[] gauge2Values = new long[] { -2, -4, -6, -8, -10, -12, -14, -16 };
            String[] tags = new String[] { "tag_1", "tag_2", "tag_3", "tag_4", "tag_5", "tag_6", "tag_7", "tag_8" };

            int numDocs = 256 + random().nextInt(1024);
            int numHosts = numDocs / 20;
            for (int i = 0; i < numDocs; i++) {
                var d = new Document();

                int batchIndex = i / numHosts;
                String hostName = String.format(Locale.ROOT, "host-%03d", batchIndex);
                long timestamp = lowerBound + (1000L * i);

                d.add(new SortedDocValuesField(hostnameField, new BytesRef(hostName)));
                // Index sorting doesn't work with NumericDocValuesField:
                d.add(new SortedNumericDocValuesField(timestampField, timestamp));

                if (random().nextBoolean()) {
                    d.add(new NumericDocValuesField("counter_1", counter1++));
                }
                if (random().nextBoolean()) {
                    d.add(new SortedNumericDocValuesField("counter_2", counter2++));
                }
                if (random().nextBoolean()) {
                    d.add(new SortedNumericDocValuesField("gauge_1", gauge1Values[i % gauge1Values.length]));
                }
                if (random().nextBoolean()) {
                    int numGauge2 = 1 + random().nextInt(8);
                    for (int j = 0; j < numGauge2; j++) {
                        d.add(new SortedNumericDocValuesField("gauge_2", gauge2Values[(i + j) % gauge2Values.length]));
                    }
                }
                if (random().nextBoolean()) {
                    int numTags = 1 + random().nextInt(8);
                    for (int j = 0; j < numTags; j++) {
                        d.add(new SortedSetDocValuesField("tags", new BytesRef(tags[j])));
                    }
                }
                if (random().nextBoolean()) {
                    int randomIndex = random().nextInt(tags.length);
                    d.add(new SortedDocValuesField("other_tag", new BytesRef(tags[randomIndex])));
                }
                if (random().nextBoolean()) {
                    int randomIndex = random().nextInt(tags.length);
                    d.add(new BinaryDocValuesField("tags_as_bytes", new BytesRef(tags[randomIndex])));
                }

                iw.addDocument(d);
                if (i % 100 == 0) {
                    iw.commit();
                }
            }
            iw.commit();

            iw.forceMerge(1);

            // For asserting using binary search later on:
            Arrays.sort(gauge2Values);

            try (var reader = DirectoryReader.open(iw)) {
                assertEquals(1, reader.leaves().size());
                assertEquals(numDocs, reader.maxDoc());
                var leaf = reader.leaves().getFirst().reader();
                var hostNameDV = leaf.getSortedDocValues(hostnameField);
                assertNotNull(hostNameDV);
                var timestampDV = DocValues.unwrapSingleton(leaf.getSortedNumericDocValues(timestampField));
                assertNotNull(timestampDV);
                var counterOneDV = leaf.getNumericDocValues("counter_1");
                assertNotNull(counterOneDV);
                var counterTwoDV = leaf.getSortedNumericDocValues("counter_2");
                assertNotNull(counterTwoDV);
                var gaugeOneDV = leaf.getSortedNumericDocValues("gauge_1");
                assertNotNull(gaugeOneDV);
                var gaugeTwoDV = leaf.getSortedNumericDocValues("gauge_2");
                assertNotNull(gaugeTwoDV);
                var tagsDV = leaf.getSortedSetDocValues("tags");
                assertNotNull(tagsDV);
                var otherTagDV = leaf.getSortedDocValues("other_tag");
                assertNotNull(otherTagDV);
                var tagBytesDV = leaf.getBinaryDocValues("tags_as_bytes");
                assertNotNull(tagBytesDV);
                for (int i = 0; i < numDocs; i++) {
                    assertEquals(i, hostNameDV.nextDoc());
                    int batchIndex = i / numHosts;
                    assertEquals(batchIndex, hostNameDV.ordValue());
                    String expectedHostName = String.format(Locale.ROOT, "host-%03d", batchIndex);
                    assertEquals(expectedHostName, hostNameDV.lookupOrd(hostNameDV.ordValue()).utf8ToString());

                    assertEquals(i, timestampDV.nextDoc());
                    long timestamp = timestampDV.longValue();
                    long upperBound = lowerBound + (1000L * numDocs);
                    assertTrue(
                        "unexpected timestamp [" + timestamp + "], expected between [" + lowerBound + "] and [" + upperBound + "]",
                        timestamp >= lowerBound && timestamp < upperBound
                    );

                    if (counterOneDV.advanceExact(i)) {
                        long counterOneValue = counterOneDV.longValue();
                        assertTrue("unexpected counter [" + counterOneValue + "]", counterOneValue >= 0 && counterOneValue < counter1);
                    }

                    if (counterTwoDV.advanceExact(i)) {
                        assertEquals(1, counterTwoDV.docValueCount());
                        long counterTwoValue = counterTwoDV.nextValue();
                        assertTrue("unexpected counter [" + counterTwoValue + "]", counterTwoValue > 0 && counterTwoValue <= counter2);
                    }

                    if (gaugeOneDV.advanceExact(i)) {
                        assertEquals(1, gaugeOneDV.docValueCount());
                        long gaugeOneValue = gaugeOneDV.nextValue();
                        assertTrue("unexpected gauge [" + gaugeOneValue + "]", Arrays.binarySearch(gauge1Values, gaugeOneValue) >= 0);
                    }

                    if (gaugeTwoDV.advanceExact(i)) {
                        for (int j = 0; j < gaugeTwoDV.docValueCount(); j++) {
                            long gaugeTwoValue = gaugeTwoDV.nextValue();
                            assertTrue("unexpected gauge [" + gaugeTwoValue + "]", Arrays.binarySearch(gauge2Values, gaugeTwoValue) >= 0);
                        }
                    }

                    if (tagsDV.advanceExact(i)) {
                        for (int j = 0; j < tagsDV.docValueCount(); j++) {
                            long ordinal = tagsDV.nextOrd();
                            String actualTag = tagsDV.lookupOrd(ordinal).utf8ToString();
                            assertTrue("unexpected tag [" + actualTag + "]", Arrays.binarySearch(tags, actualTag) >= 0);
                        }
                    }
                    if (otherTagDV.advanceExact(i)) {
                        int ordinal = otherTagDV.ordValue();
                        String actualTag = otherTagDV.lookupOrd(ordinal).utf8ToString();
                        assertTrue("unexpected tag [" + actualTag + "]", Arrays.binarySearch(tags, actualTag) >= 0);
                    }

                    if (tagBytesDV.advanceExact(i)) {
                        BytesRef tagBytesValue = tagBytesDV.binaryValue();
                        assertTrue("unexpected bytes " + tagBytesValue, Arrays.binarySearch(tags, tagBytesValue.utf8ToString()) >= 0);
                    }
                }
            }
        }
    }

    public void testWithNoValueMultiValue() throws Exception {
        String timestampField = TIMESTAMP_FIELD;
        String hostnameField = HOSTNAME_FIELD;
        long lowerBound = BASE_TIMESTAMP;
        int numRounds = 32 + random().nextInt(32);
        int numDocsPerRound = 64 + random().nextInt(64);

        var config = getTimeSeriesIndexWriterConfig(hostnameField, timestampField);
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {
            long[] gauge1Values = new long[] { 2, 4, 6, 8, 10, 12, 14, 16 };
            String[] tags = new String[] { "tag_1", "tag_2", "tag_3", "tag_4", "tag_5", "tag_6", "tag_7", "tag_8" };
            {
                long timestamp = lowerBound;
                for (int i = 0; i < numRounds; i++) {
                    int r = random().nextInt(10);
                    for (int j = 0; j < numDocsPerRound; j++) {
                        var d = new Document();
                        // host in reverse, otherwise merging will detect that segments are already ordered and will use sequential docid
                        // merger:
                        String hostName = String.format(Locale.ROOT, "host-%03d", numRounds - i);
                        d.add(new SortedDocValuesField(hostnameField, new BytesRef(hostName)));
                        // Index sorting doesn't work with NumericDocValuesField:
                        d.add(new SortedNumericDocValuesField(timestampField, timestamp++));

                        if (r % 10 == 5) {
                            // sometimes no values
                        } else if (r % 10 > 5) {
                            // often single value:
                            d.add(new SortedNumericDocValuesField("gauge_1", gauge1Values[j % gauge1Values.length]));
                            d.add(new SortedSetDocValuesField("tags", new BytesRef(tags[j % tags.length])));
                        } else {
                            // otherwise multiple values:
                            int numValues = 2 + random().nextInt(4);
                            for (int k = 0; k < numValues; k++) {
                                d.add(new SortedNumericDocValuesField("gauge_1", gauge1Values[(j + k) % gauge1Values.length]));
                                d.add(new SortedSetDocValuesField("tags", new BytesRef(tags[(j + k) % tags.length])));
                            }
                        }
                        iw.addDocument(d);
                    }
                    iw.commit();
                }
                iw.forceMerge(1);
            }

            int numDocs = numRounds * numDocsPerRound;
            try (var reader = DirectoryReader.open(iw)) {
                assertEquals(1, reader.leaves().size());
                assertEquals(numDocs, reader.maxDoc());
                var leaf = reader.leaves().getFirst().reader();
                var hostNameDV = leaf.getSortedDocValues(hostnameField);
                assertNotNull(hostNameDV);
                var timestampDV = DocValues.unwrapSingleton(leaf.getSortedNumericDocValues(timestampField));
                assertNotNull(timestampDV);
                var gaugeOneDV = leaf.getSortedNumericDocValues("gauge_1");
                assertNotNull(gaugeOneDV);
                var tagsDV = leaf.getSortedSetDocValues("tags");
                assertNotNull(tagsDV);
                for (int i = 0; i < numDocs; i++) {
                    assertEquals(i, hostNameDV.nextDoc());
                    String actualHostName = hostNameDV.lookupOrd(hostNameDV.ordValue()).utf8ToString();
                    assertTrue("unexpected host name:" + actualHostName, actualHostName.startsWith("host-"));

                    assertEquals(i, timestampDV.nextDoc());
                    long timestamp = timestampDV.longValue();
                    long upperBound = lowerBound + numDocs;
                    assertTrue(
                        "unexpected timestamp [" + timestamp + "], expected between [" + lowerBound + "] and [" + upperBound + "]",
                        timestamp >= lowerBound && timestamp < upperBound
                    );
                    if (gaugeOneDV.advanceExact(i)) {
                        for (int j = 0; j < gaugeOneDV.docValueCount(); j++) {
                            long value = gaugeOneDV.nextValue();
                            assertTrue("unexpected gauge [" + value + "]", Arrays.binarySearch(gauge1Values, value) >= 0);
                        }
                    }
                    if (tagsDV.advanceExact(i)) {
                        for (int j = 0; j < tagsDV.docValueCount(); j++) {
                            long ordinal = tagsDV.nextOrd();
                            String actualTag = tagsDV.lookupOrd(ordinal).utf8ToString();
                            assertTrue("unexpected tag [" + actualTag + "]", Arrays.binarySearch(tags, actualTag) >= 0);
                        }
                    }
                }
            }
        }
    }

    public void testOptionalLengthReaderDenseToLengthValues() throws Exception {
        final String timestampField = TIMESTAMP_FIELD;
        final String binaryFixedField = "binary_variable";
        final String binaryVariableField = "binary_fixed";
        final int binaryFixedLength = randomIntBetween(0, 100);
        long currentTimestamp = BASE_TIMESTAMP;

        var config = getTimeSeriesIndexWriterConfig(null, timestampField);
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {
            List<BytesRef> binaryVariableValues = new ArrayList<>();
            int numDocs = 256 + random().nextInt(8096);

            for (int i = 0; i < numDocs; i++) {
                var d = new Document();
                long timestamp = currentTimestamp;
                // Index sorting doesn't work with NumericDocValuesField:
                d.add(SortedNumericDocValuesField.indexedField(timestampField, timestamp));

                binaryVariableValues.add(new BytesRef(randomAlphaOfLength(between(0, 100))));
                d.add(new BinaryDocValuesField(binaryFixedField, new BytesRef(randomAlphaOfLength(binaryFixedLength))));
                d.add(new BinaryDocValuesField(binaryVariableField, binaryVariableValues.getLast()));

                iw.addDocument(d);
                if (i % 100 == 0) {
                    iw.commit();
                }
                if (i < numDocs - 1) {
                    currentTimestamp += 1000L;
                }
            }
            iw.commit();

            try (var reader = DirectoryReader.open(iw)) {
                for (var leaf : reader.leaves()) {
                    var binaryFixedDV = getTSDBBinaryValues(leaf.reader(), binaryFixedField);
                    var binaryVariableDV = getTSDBBinaryValues(leaf.reader(), binaryVariableField);

                    NumericDocValues fixedLengthReader = binaryFixedDV.toLengthValues();
                    NumericDocValues variableLengthReader = binaryVariableDV.toLengthValues();

                    int maxDoc = leaf.reader().maxDoc();
                    for (int i = 0; i < maxDoc; i++) {
                        assertTrue(fixedLengthReader.advanceExact(i));
                        assertEquals(binaryFixedLength, fixedLengthReader.longValue());

                        assertTrue(variableLengthReader.advanceExact(i));
                        assertEquals(binaryVariableValues.removeLast().length, variableLengthReader.longValue());
                    }
                }
            }
        }
    }

    public void testOptionalLengthReaderSparseToLengthValues() throws Exception {
        final String timestampField = TIMESTAMP_FIELD;
        final String binaryFixedField = "binary_variable";
        final String binaryVariableField = "binary_fixed";
        final int binaryFixedLength = randomIntBetween(0, 100);
        long currentTimestamp = BASE_TIMESTAMP;

        var config = getTimeSeriesIndexWriterConfig(null, timestampField);
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {
            List<BytesRef> binaryVariableValues = new ArrayList<>();
            int numDocs = 256 + random().nextInt(8096);

            for (int i = 0; i < numDocs; i++) {
                var d = new Document();
                long timestamp = currentTimestamp;
                // Index sorting doesn't work with NumericDocValuesField:
                d.add(SortedNumericDocValuesField.indexedField(timestampField, timestamp));

                if (randomBoolean()) {
                    binaryVariableValues.add(new BytesRef(randomAlphaOfLength(between(0, 100))));
                    d.add(new BinaryDocValuesField(binaryFixedField, new BytesRef(randomAlphaOfLength(binaryFixedLength))));
                    d.add(new BinaryDocValuesField(binaryVariableField, binaryVariableValues.getLast()));
                } else {
                    binaryVariableValues.add(null);
                }

                iw.addDocument(d);
                if (i % 100 == 0) {
                    iw.commit();
                }
                if (i < numDocs - 1) {
                    currentTimestamp += 1000L;
                }
            }
            iw.commit();

            try (var reader = DirectoryReader.open(iw)) {
                for (var leaf : reader.leaves()) {
                    var binaryFixedDV = getTSDBBinaryValues(leaf.reader(), binaryFixedField);
                    var binaryVariableDV = getTSDBBinaryValues(leaf.reader(), binaryVariableField);

                    int maxDoc = leaf.reader().maxDoc();
                    // No docs in this segment had these fields, so doc values are null
                    if (binaryFixedDV == null) {
                        assertNull(binaryVariableDV);
                        for (int i = 0; i < maxDoc; i++) {
                            assertNull(binaryVariableValues.removeLast());
                        }
                        continue;
                    }

                    NumericDocValues fixedLengthReader = binaryFixedDV.toLengthValues();
                    NumericDocValues variableLengthReader = binaryVariableDV.toLengthValues();

                    for (int i = 0; i < maxDoc; i++) {
                        BytesRef expectedVariableLength = binaryVariableValues.removeLast();
                        if (expectedVariableLength == null) {
                            assertFalse(fixedLengthReader.advanceExact(i));
                            assertFalse(variableLengthReader.advanceExact(i));
                        } else {
                            assertTrue(fixedLengthReader.advanceExact(i));
                            assertEquals(binaryFixedLength, fixedLengthReader.longValue());

                            assertTrue(variableLengthReader.advanceExact(i));
                            assertEquals(expectedVariableLength.length, variableLengthReader.longValue());
                        }
                    }
                }
            }
        }
    }

    public void testOptionalLengthReaderDense() throws Exception {
        final String timestampField = TIMESTAMP_FIELD;
        final String binaryFixedField = "binary_variable";
        final String binaryVariableField = "binary_fixed";
        final int binaryFixedLength = randomIntBetween(0, 100);
        long currentTimestamp = BASE_TIMESTAMP;

        var config = getTimeSeriesIndexWriterConfig(null, timestampField);
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {
            List<BytesRef> binaryVariableValues = new ArrayList<>();
            int numDocs = 256 + random().nextInt(8096);

            for (int i = 0; i < numDocs; i++) {
                var d = new Document();
                long timestamp = currentTimestamp;
                // Index sorting doesn't work with NumericDocValuesField:
                d.add(SortedNumericDocValuesField.indexedField(timestampField, timestamp));

                binaryVariableValues.add(new BytesRef(randomAlphaOfLength(between(0, 100))));
                d.add(new BinaryDocValuesField(binaryFixedField, new BytesRef(randomAlphaOfLength(binaryFixedLength))));
                d.add(new BinaryDocValuesField(binaryVariableField, binaryVariableValues.getLast()));

                iw.addDocument(d);
                if (i % 100 == 0) {
                    iw.commit();
                }
                if (i < numDocs - 1) {
                    currentTimestamp += 1000L;
                }
            }
            iw.commit();

            var factory = TestBlock.factory();
            try (var reader = DirectoryReader.open(iw)) {
                for (var leaf : reader.leaves()) {
                    var binaryFixedDV = getTSDBBinaryValues(leaf.reader(), binaryFixedField);
                    var binaryVariableDV = getTSDBBinaryValues(leaf.reader(), binaryVariableField);

                    int maxDoc = leaf.reader().maxDoc();
                    for (int i = 0; i < maxDoc;) {
                        int size = Math.max(1, random().nextInt(0, maxDoc - i));
                        var docs = TestBlock.docs(IntStream.range(i, i + size).toArray());
                        {
                            // bulk loading binary fixed length field:
                            var block = (TestBlock) binaryFixedDV.tryReadLength(factory, docs, 0, random().nextBoolean());
                            assertNotNull(block);
                            assertEquals(size, block.size());

                            for (int j = 0; j < block.size(); j++) {
                                var actual = (int) block.get(j);
                                assertEquals(binaryFixedLength, actual);
                            }
                        }
                        {
                            // bulk loading binary variable length field:
                            var block = (TestBlock) binaryVariableDV.tryReadLength(factory, docs, 0, random().nextBoolean());
                            assertNotNull(block);
                            assertEquals(size, block.size());
                            for (int j = 0; j < block.size(); j++) {
                                var actual = (int) block.get(j);
                                var expected = binaryVariableValues.removeLast().length;
                                assertEquals(expected, actual);
                            }
                        }

                        i += size;
                    }
                }
            }

            // Now bulk reader from one big segment and use random offset:
            iw.forceMerge(1);
            try (var reader = DirectoryReader.open(iw)) {
                int randomOffset = random().nextInt(numDocs / 4);
                assertEquals(1, reader.leaves().size());
                assertEquals(numDocs, reader.maxDoc());
                var leafReader = reader.leaves().getFirst().reader();
                int maxDoc = leafReader.maxDoc();
                int size = maxDoc - randomOffset;

                {
                    var binaryFixedDV = getTSDBBinaryValues(leafReader, binaryFixedField);
                    var binaryVariableDV = getTSDBBinaryValues(leafReader, binaryVariableField);
                    var docs = TestBlock.docs(IntStream.range(0, maxDoc).toArray());

                    // Separate doc values to bulk load and use as expected values
                    var expectedBinaryFixedDV = getTSDBBinaryValues(leafReader, binaryFixedField);
                    var expectedBinaryVariableDV = getTSDBBinaryValues(leafReader, binaryVariableField);

                    // Test fixed length
                    var fixedBinaryBlock = (TestBlock) binaryFixedDV.tryReadLength(factory, docs, randomOffset, false);
                    assertLengthDenseBlock(fixedBinaryBlock, size, randomOffset, docs, expectedBinaryFixedDV);

                    // Test variable length
                    var variableBinaryBlock = (TestBlock) binaryVariableDV.tryReadLength(factory, docs, randomOffset, false);
                    assertLengthDenseBlock(variableBinaryBlock, size, randomOffset, docs, expectedBinaryVariableDV);
                }

                {
                    // And finally docs with gaps:
                    var docs = TestBlock.docs(IntStream.range(0, maxDoc).filter(docId -> docId == 0 || docId % 64 != 0).toArray());
                    size = docs.count();

                    // Doc values to call tryReadLength on:
                    var binaryFixedDV = getTSDBBinaryValues(leafReader, binaryFixedField);
                    var binaryVariableDV = getTSDBBinaryValues(leafReader, binaryVariableField);

                    // Doc values to get expected lengths from
                    var expectedBinaryFixedDV = getTSDBBinaryValues(leafReader, binaryFixedField);
                    var expectedBinaryVariableDV = getTSDBBinaryValues(leafReader, binaryVariableField);

                    // Test fixed length
                    var fixedBinaryBlock = (TestBlock) binaryFixedDV.tryReadLength(factory, docs, 0, false);
                    assertLengthDenseBlock(fixedBinaryBlock, size, 0, docs, expectedBinaryFixedDV);

                    // Test variable length
                    var variableBinaryBlock = (TestBlock) binaryVariableDV.tryReadLength(factory, docs, 0, false);
                    assertLengthDenseBlock(variableBinaryBlock, size, 0, docs, expectedBinaryVariableDV);
                }
            }
        }
    }

    public void testOptionalLengthReaderSparse() throws Exception {
        final String timestampField = TIMESTAMP_FIELD;
        final String binaryFixedField = "binary_variable";
        final String binaryVariableField = "binary_fixed";
        final int binaryFixedLength = randomIntBetween(0, 100);
        long currentTimestamp = BASE_TIMESTAMP;

        var config = getTimeSeriesIndexWriterConfig(null, timestampField);
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {
            List<BytesRef> binaryVariableValues = new ArrayList<>();
            int numDocs = 256 + random().nextInt(8096);

            for (int i = 0; i < numDocs; i++) {
                var d = new Document();
                long timestamp = currentTimestamp;
                // Index sorting doesn't work with NumericDocValuesField:
                d.add(SortedNumericDocValuesField.indexedField(timestampField, timestamp));

                if (randomBoolean()) {
                    binaryVariableValues.add(new BytesRef(randomAlphaOfLength(between(0, 100))));
                    d.add(new BinaryDocValuesField(binaryFixedField, new BytesRef(randomAlphaOfLength(binaryFixedLength))));
                    d.add(new BinaryDocValuesField(binaryVariableField, binaryVariableValues.getLast()));
                } else {
                    binaryVariableValues.add(null);
                }

                iw.addDocument(d);
                if (i % 100 == 0) {
                    iw.commit();
                }
                if (i < numDocs - 1) {
                    currentTimestamp += 1000L;
                }
            }
            iw.commit();

            // Now bulk reader from one big segment and use random offset:
            var factory = TestBlock.factory();
            iw.forceMerge(1);
            try (var reader = DirectoryReader.open(iw)) {
                int randomOffset = random().nextInt(numDocs / 4);
                assertEquals(1, reader.leaves().size());
                assertEquals(numDocs, reader.maxDoc());
                var leafReader = reader.leaves().getFirst().reader();
                int maxDoc = leafReader.maxDoc();
                int size = maxDoc - randomOffset;

                {
                    var binaryFixedDV = getTSDBBinaryValues(leafReader, binaryFixedField);
                    var binaryVariableDV = getTSDBBinaryValues(leafReader, binaryVariableField);
                    var docs = TestBlock.docs(IntStream.range(0, maxDoc).toArray());

                    // Separate doc values to bulk load and use as expected values
                    var expectedBinaryFixedDV = getTSDBBinaryValues(leafReader, binaryFixedField);
                    var expectedBinaryVariableDV = getTSDBBinaryValues(leafReader, binaryVariableField);

                    // Test fixed length
                    var fixedBinaryBlock = (TestBlock) binaryFixedDV.tryReadLength(factory, docs, randomOffset, false);
                    assertLengthSparseBlock(fixedBinaryBlock, size, randomOffset, docs, expectedBinaryFixedDV);

                    // Test variable length
                    var variableBinaryBlock = (TestBlock) binaryVariableDV.tryReadLength(factory, docs, randomOffset, false);
                    assertLengthSparseBlock(variableBinaryBlock, size, randomOffset, docs, expectedBinaryVariableDV);
                }

                {
                    // And finally docs with gaps:
                    var docs = TestBlock.docs(IntStream.range(0, maxDoc).filter(docId -> docId == 0 || docId % 64 != 0).toArray());
                    size = docs.count();

                    // Doc values to call tryReadLength on:
                    var binaryFixedDV = getTSDBBinaryValues(leafReader, binaryFixedField);
                    var binaryVariableDV = getTSDBBinaryValues(leafReader, binaryVariableField);

                    // Doc values to get expected lengths from
                    var expectedBinaryFixedDV = getTSDBBinaryValues(leafReader, binaryFixedField);
                    var expectedBinaryVariableDV = getTSDBBinaryValues(leafReader, binaryVariableField);

                    // Test fixed length
                    var fixedBinaryBlock = (TestBlock) binaryFixedDV.tryReadLength(factory, docs, 0, false);
                    assertLengthSparseBlock(fixedBinaryBlock, size, 0, docs, expectedBinaryFixedDV);

                    // Test variable length
                    var variableBinaryBlock = (TestBlock) binaryVariableDV.tryReadLength(factory, docs, 0, false);
                    assertLengthSparseBlock(variableBinaryBlock, size, 0, docs, expectedBinaryVariableDV);
                }
            }
        }
    }

    private void assertLengthSparseBlock(
        TestBlock block,
        int size,
        int randomOffset,
        BlockLoader.Docs docs,
        BinaryDocValues expectedBytesRefs
    ) throws IOException {
        assertNotNull(block);
        assertEquals(size, block.size());
        for (int j = 0; j < block.size(); j++) {
            var actual = block.get(j);
            if (expectedBytesRefs.advanceExact(docs.get(randomOffset + j))) {
                var expected = expectedBytesRefs.binaryValue().length;
                assertEquals(expected, actual);
            } else {
                assertNull(actual);
            }
        }
    }

    private void assertLengthDenseBlock(
        TestBlock block,
        int size,
        int randomOffset,
        BlockLoader.Docs docs,
        BinaryDocValues expectedBytesRefs
    ) throws IOException {
        assertNotNull(block);
        assertEquals(size, block.size());
        for (int j = 0; j < block.size(); j++) {
            var actual = block.get(j);
            assert (expectedBytesRefs.advanceExact(docs.get(randomOffset + j)));
            var expected = expectedBytesRefs.binaryValue().length;
            assertEquals(expected, actual);
        }
    }

    public void testOptionalColumnAtATimeReader() throws Exception {
        final String counterField = "counter";
        final String counterFieldAsString = "counter_as_string";
        final String timestampField = TIMESTAMP_FIELD;
        final String gaugeField = "gauge";
        final boolean useCustomBinaryFormat = randomBoolean();
        final String binaryFixedField = "binary_variable";
        final String binaryVariableField = "binary_fixed";
        final int binaryFieldMaxLength = randomIntBetween(1, 20);
        long currentTimestamp = BASE_TIMESTAMP;
        long currentCounter = 10_000_000;

        var config = getTimeSeriesIndexWriterConfig(null, timestampField);
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {
            long[] gauge1Values = new long[] { 2, 4, 6, 8, 10, 12, 14, 16 };
            List<BytesRef> binaryFixedValues = new ArrayList<>();
            Set<BytesRef> uniqueBinaryFixedValues = new HashSet<>();
            List<BytesRef> binaryVariableValues = new ArrayList<>();
            Set<BytesRef> uniqueBinaryVariableValues = new HashSet<>();
            int numDocs = 256 + random().nextInt(8096);

            for (int i = 0; i < numDocs; i++) {
                binaryFixedValues.add(new BytesRef(randomAlphaOfLength(binaryFieldMaxLength)));
                uniqueBinaryFixedValues.add(binaryFixedValues.getLast());
                binaryVariableValues.add(new BytesRef(randomAlphaOfLength(between(0, binaryFieldMaxLength))));
                uniqueBinaryVariableValues.add(binaryVariableValues.getLast());
                var d = new Document();
                long timestamp = currentTimestamp;
                // Index sorting doesn't work with NumericDocValuesField:
                d.add(SortedNumericDocValuesField.indexedField(timestampField, timestamp));
                d.add(new SortedNumericDocValuesField(counterField, currentCounter));
                d.add(new SortedSetDocValuesField(counterFieldAsString, new BytesRef(Long.toString(currentCounter))));
                d.add(new SortedNumericDocValuesField(gaugeField, gauge1Values[i % gauge1Values.length]));
                if (useCustomBinaryFormat) {
                    byte[] bytes = binaryFixedValues.getLast().utf8ToString().getBytes(StandardCharsets.UTF_8);
                    d.add(new CustomBinaryDocValuesField(binaryFixedField, bytes));
                } else {
                    d.add(new BinaryDocValuesField(binaryFixedField, binaryFixedValues.getLast()));
                }
                if (useCustomBinaryFormat) {
                    byte[] bytes = binaryVariableValues.getLast().utf8ToString().getBytes(StandardCharsets.UTF_8);
                    d.add(new CustomBinaryDocValuesField(binaryVariableField, bytes));
                } else {
                    d.add(new BinaryDocValuesField(binaryVariableField, binaryVariableValues.getLast()));
                }

                iw.addDocument(d);
                if (i % 100 == 0) {
                    iw.commit();
                }
                if (i < numDocs - 1) {
                    currentTimestamp += 1000L;
                    currentCounter++;
                }
            }
            iw.commit();
            var factory = TestBlock.factory();
            final long lastIndexedTimestamp = currentTimestamp;
            final long lastIndexedCounter = currentCounter;
            try (var reader = DirectoryReader.open(iw)) {
                int gaugeIndex = numDocs;
                for (var leaf : reader.leaves()) {
                    var timestampDV = getBaseDenseNumericValues(leaf.reader(), timestampField);
                    var counterDV = getBaseDenseNumericValues(leaf.reader(), counterField);
                    var gaugeDV = getBaseDenseNumericValues(leaf.reader(), gaugeField);
                    var stringCounterDV = getBaseSortedDocValues(leaf.reader(), counterFieldAsString);
                    var binaryFixedDV = getTSDBBinaryValues(leaf.reader(), binaryFixedField);
                    var binaryVariableDV = getTSDBBinaryValues(leaf.reader(), binaryVariableField);

                    int maxDoc = leaf.reader().maxDoc();
                    for (int i = 0; i < maxDoc;) {
                        int size = Math.max(1, random().nextInt(0, maxDoc - i));
                        var docs = TestBlock.docs(IntStream.range(i, i + size).toArray());
                        int docIdEnd = docs.get(docs.count() - 1);

                        {
                            // bulk loading timestamp:
                            var block = (TestBlock) timestampDV.tryRead(factory, docs, 0, random().nextBoolean(), null, false, false);
                            assertEquals(timestampDV.docID(), docIdEnd);
                            assertNotNull(block);
                            assertEquals(size, block.size());
                            for (int j = 0; j < block.size(); j++) {
                                long actualTimestamp = (long) block.get(j);
                                long expectedTimestamp = currentTimestamp;
                                assertEquals(expectedTimestamp, actualTimestamp);
                                currentTimestamp -= 1000L;
                            }
                        }
                        {
                            // bulk loading counter field:
                            var block = (TestBlock) counterDV.tryRead(factory, docs, 0, random().nextBoolean(), null, false, false);
                            assertEquals(counterDV.docID(), docIdEnd);
                            assertNotNull(block);
                            assertEquals(size, block.size());
                            var stringBlock = (TestBlock) stringCounterDV.tryRead(
                                factory,
                                docs,
                                0,
                                random().nextBoolean(),
                                null,
                                false,
                                false
                            );
                            assertEquals(stringCounterDV.docID(), docIdEnd);
                            assertNotNull(stringBlock);
                            assertEquals(size, stringBlock.size());
                            for (int j = 0; j < block.size(); j++) {
                                long expectedCounter = currentCounter;
                                long actualCounter = (long) block.get(j);
                                assertEquals(expectedCounter, actualCounter);

                                var expectedStringCounter = Long.toString(actualCounter);
                                var actualStringCounter = ((BytesRef) stringBlock.get(j)).utf8ToString();
                                assertEquals(expectedStringCounter, actualStringCounter);

                                currentCounter--;
                            }
                        }
                        {
                            // bulk loading gauge field:
                            var block = (TestBlock) gaugeDV.tryRead(factory, docs, 0, random().nextBoolean(), null, false, false);
                            assertEquals(gaugeDV.docID(), docIdEnd);
                            assertNotNull(block);
                            assertEquals(size, block.size());
                            for (int j = 0; j < block.size(); j++) {
                                long actualGauge = (long) block.get(j);
                                long expectedGauge = gauge1Values[--gaugeIndex % gauge1Values.length];
                                assertEquals(expectedGauge, actualGauge);
                            }
                        }
                        {
                            // bulk loading binary fixed length field:
                            var block = (TestBlock) binaryFixedDV.tryRead(
                                factory,
                                docs,
                                0,
                                random().nextBoolean(),
                                null,
                                false,
                                useCustomBinaryFormat
                            );
                            assertEquals(binaryFixedDV.docID(), docIdEnd);
                            assertNotNull(block);
                            assertEquals(size, block.size());
                            for (int j = 0; j < block.size(); j++) {
                                var actual = (BytesRef) block.get(j);
                                var expected = binaryFixedValues.removeLast();
                                assertEquals(expected, actual);
                            }
                        }
                        {
                            // bulk loading binary variable length field:
                            var block = (TestBlock) binaryVariableDV.tryRead(
                                factory,
                                docs,
                                0,
                                random().nextBoolean(),
                                null,
                                false,
                                useCustomBinaryFormat
                            );
                            assertEquals(binaryVariableDV.docID(), docIdEnd);
                            assertNotNull(block);
                            assertEquals(size, block.size());
                            for (int j = 0; j < block.size(); j++) {
                                var actual = (BytesRef) block.get(j);
                                var expected = binaryVariableValues.removeLast();
                                assertEquals(expected, actual);
                            }
                        }

                        i += size;
                    }
                }
            }

            // Now bulk reader from one big segment and use random offset:
            iw.forceMerge(1);
            var blockFactory = TestBlock.factory();
            try (var reader = DirectoryReader.open(iw)) {
                int randomOffset = random().nextInt(numDocs / 4);
                currentTimestamp = lastIndexedTimestamp - (randomOffset * 1000L);
                currentCounter = lastIndexedCounter - randomOffset;
                assertEquals(1, reader.leaves().size());
                assertEquals(numDocs, reader.maxDoc());
                var leafReader = reader.leaves().getFirst().reader();
                int maxDoc = leafReader.maxDoc();
                int size = maxDoc - randomOffset;
                int gaugeIndex = size;

                var timestampDV = getBaseDenseNumericValues(leafReader, timestampField);
                var counterDV = getBaseDenseNumericValues(leafReader, counterField);
                var gaugeDV = getBaseDenseNumericValues(leafReader, gaugeField);
                var stringCounterDV = getBaseSortedDocValues(leafReader, counterFieldAsString);
                var binaryFixedDV = getTSDBBinaryValues(leafReader, binaryFixedField);
                var binaryVariableDV = getTSDBBinaryValues(leafReader, binaryVariableField);

                var docs = TestBlock.docs(IntStream.range(0, maxDoc).toArray());
                int docIdEnd = docs.get(docs.count() - 1);
                {
                    // bulk loading timestamp:
                    var block = (TestBlock) timestampDV.tryRead(blockFactory, docs, randomOffset, false, null, false, false);
                    assertEquals(timestampDV.docID(), docIdEnd);
                    assertNotNull(block);
                    assertEquals(size, block.size());
                    for (int j = 0; j < block.size(); j++) {
                        long actualTimestamp = (long) block.get(j);
                        long expectedTimestamp = currentTimestamp;
                        assertEquals(expectedTimestamp, actualTimestamp);
                        currentTimestamp -= 1000L;
                    }
                }
                {
                    // bulk loading counter field:
                    var block = (TestBlock) counterDV.tryRead(factory, docs, randomOffset, false, null, false, false);
                    assertEquals(counterDV.docID(), docIdEnd);
                    assertNotNull(block);
                    assertEquals(size, block.size());

                    var stringBlock = (TestBlock) stringCounterDV.tryRead(factory, docs, randomOffset, false, null, false, false);
                    assertEquals(stringCounterDV.docID(), docIdEnd);
                    assertNotNull(stringBlock);
                    assertEquals(size, stringBlock.size());

                    for (int j = 0; j < block.size(); j++) {
                        long actualCounter = (long) block.get(j);
                        long expectedCounter = currentCounter;
                        assertEquals(expectedCounter, actualCounter);

                        var expectedStringCounter = Long.toString(actualCounter);
                        var actualStringCounter = ((BytesRef) stringBlock.get(j)).utf8ToString();
                        assertEquals(expectedStringCounter, actualStringCounter);

                        currentCounter--;
                    }
                }
                {
                    // bulk loading gauge field:
                    var block = (TestBlock) gaugeDV.tryRead(factory, docs, randomOffset, false, null, false, false);
                    assertEquals(gaugeDV.docID(), docIdEnd);
                    assertNotNull(block);
                    assertEquals(size, block.size());
                    for (int j = 0; j < block.size(); j++) {
                        long actualGauge = (long) block.get(j);
                        long expectedGauge = gauge1Values[--gaugeIndex % gauge1Values.length];
                        assertEquals(expectedGauge, actualGauge);
                    }
                }
                {
                    // bulk loading binary fixed length field:
                    var block = (TestBlock) binaryFixedDV.tryRead(factory, docs, randomOffset, false, null, false, useCustomBinaryFormat);
                    assertEquals(binaryFixedDV.docID(), docIdEnd);
                    assertNotNull(block);
                    assertEquals(size, block.size());
                    for (int j = 0; j < block.size(); j++) {
                        var actual = (BytesRef) block.get(j);
                        assertTrue("unexpected value [" + actual.utf8ToString() + "]", uniqueBinaryFixedValues.contains(actual));
                    }
                }
                {
                    // bulk loading binary variable length field:
                    var block = (TestBlock) binaryVariableDV.tryRead(
                        factory,
                        docs,
                        randomOffset,
                        false,
                        null,
                        false,
                        useCustomBinaryFormat
                    );
                    assertEquals(binaryVariableDV.docID(), docIdEnd);
                    assertNotNull(block);
                    assertEquals(size, block.size());
                    for (int j = 0; j < block.size(); j++) {
                        var actual = (BytesRef) block.get(j);
                        assertTrue("unexpected value [" + actual.utf8ToString() + "]", uniqueBinaryVariableValues.contains(actual));
                    }
                }

                final int keepPercent = between(1, 99);
                final int[] docsWithGaps = IntStream.range(0, maxDoc)
                    .filter(docId -> docId == 0 || docId == maxDoc - 1 || between(1, 100) <= keepPercent)
                    .toArray();
                docs = TestBlock.docs(docsWithGaps);
                docIdEnd = docs.get(docs.count() - 1);
                size = docs.count();
                // Test against values loaded using normal doc value apis:
                long[] expectedCounters = new long[size];
                counterDV = getBaseDenseNumericValues(leafReader, counterField);
                List<BytesRef> expectedFixedBinaryValues = new ArrayList<>();
                binaryFixedDV = getTSDBBinaryValues(leafReader, binaryFixedField);
                List<BytesRef> expectedVariableBinaryValues = new ArrayList<>();
                binaryVariableDV = getTSDBBinaryValues(leafReader, binaryVariableField);
                final var cdvReader = new CustomBinaryDocValuesReader();
                for (int i = 0; i < docs.count(); i++) {
                    int docId = docs.get(i);
                    counterDV.advanceExact(docId);
                    expectedCounters[i] = counterDV.longValue();
                    binaryFixedDV.advanceExact(docId);
                    if (useCustomBinaryFormat) {
                        cdvReader.read(binaryFixedDV.binaryValue(), new BytesRefBuilderStub() {
                            @Override
                            public BlockLoader.BytesRefBuilder appendBytesRef(BytesRef value) {
                                expectedFixedBinaryValues.add(BytesRef.deepCopyOf(value));
                                return this;
                            }
                        });
                        binaryVariableDV.advanceExact(docId);
                        cdvReader.read(binaryVariableDV.binaryValue(), new BytesRefBuilderStub() {
                            @Override
                            public BlockLoader.BytesRefBuilder appendBytesRef(BytesRef value) {
                                expectedVariableBinaryValues.add(BytesRef.deepCopyOf(value));
                                return this;
                            }
                        });
                    } else {
                        expectedFixedBinaryValues.add(BytesRef.deepCopyOf(binaryFixedDV.binaryValue()));
                        binaryVariableDV.advanceExact(docId);
                        expectedVariableBinaryValues.add(BytesRef.deepCopyOf(binaryVariableDV.binaryValue()));
                    }

                }
                counterDV = getBaseDenseNumericValues(leafReader, counterField);
                stringCounterDV = getBaseSortedDocValues(leafReader, counterFieldAsString);
                binaryFixedDV = getTSDBBinaryValues(leafReader, binaryFixedField);
                binaryVariableDV = getTSDBBinaryValues(leafReader, binaryVariableField);
                {
                    // bulk loading counter field:
                    var block = (TestBlock) counterDV.tryRead(factory, docs, 0, false, null, false, false);
                    assertEquals(counterDV.docID(), docIdEnd);
                    assertNotNull(block);
                    assertEquals(size, block.size());

                    var stringBlock = (TestBlock) stringCounterDV.tryRead(factory, docs, 0, false, null, false, false);
                    assertEquals(stringCounterDV.docID(), docIdEnd);
                    assertNotNull(stringBlock);
                    assertEquals(size, stringBlock.size());

                    var fixedBinaryBlock = (TestBlock) binaryFixedDV.tryRead(factory, docs, 0, false, null, false, useCustomBinaryFormat);
                    assertEquals(binaryFixedDV.docID(), docIdEnd);
                    assertNotNull(fixedBinaryBlock);
                    assertEquals(size, fixedBinaryBlock.size());

                    var variableBinaryBlock = (TestBlock) binaryVariableDV.tryRead(
                        factory,
                        docs,
                        0,
                        false,
                        null,
                        false,
                        useCustomBinaryFormat
                    );
                    assertEquals(binaryVariableDV.docID(), docIdEnd);
                    assertNotNull(variableBinaryBlock);
                    assertEquals(size, variableBinaryBlock.size());

                    for (int j = 0; j < block.size(); j++) {
                        long actualCounter = (long) block.get(j);
                        long expectedCounter = expectedCounters[j];
                        assertEquals(expectedCounter, actualCounter);

                        var expectedStringCounter = Long.toString(actualCounter);
                        var actualStringCounter = ((BytesRef) stringBlock.get(j)).utf8ToString();
                        assertEquals(expectedStringCounter, actualStringCounter);

                        var expectedFixedBinary = expectedFixedBinaryValues.get(j);
                        var actualFixedBinary = (BytesRef) fixedBinaryBlock.get(j);
                        assertEquals(expectedFixedBinary, actualFixedBinary);

                        var expectedVariableBinary = expectedVariableBinaryValues.get(j);
                        var actualVariableBinary = (BytesRef) variableBinaryBlock.get(j);
                        assertEquals(expectedVariableBinary, actualVariableBinary);
                    }
                }
                {
                    // gather values and append once per block
                    final int split = between(1, size - 1);
                    final int firstOffset = between(0, split - 1);
                    counterDV = getBaseDenseNumericValues(leafReader, counterField);

                    var firstDocs = TestBlock.docs(Arrays.copyOfRange(docsWithGaps, 0, split));
                    var firstBlock = (TestBlock) counterDV.tryRead(factory, firstDocs, firstOffset, false, null, false, false);
                    assertEquals(counterDV.docID(), docsWithGaps[split - 1]);
                    assertNotNull(firstBlock);
                    assertEquals(split - firstOffset, firstBlock.size());
                    for (int j = 0; j < firstBlock.size(); j++) {
                        assertEquals(expectedCounters[firstOffset + j], (long) firstBlock.get(j));
                    }

                    var secondDocs = TestBlock.docs(Arrays.copyOfRange(docsWithGaps, split, size));
                    var secondBlock = (TestBlock) counterDV.tryRead(factory, secondDocs, 0, false, null, false, false);
                    assertEquals(counterDV.docID(), docIdEnd);
                    assertNotNull(secondBlock);
                    assertEquals(size - split, secondBlock.size());
                    for (int j = 0; j < secondBlock.size(); j++) {
                        assertEquals(expectedCounters[split + j], (long) secondBlock.get(j));
                    }
                }
            }
        }
    }

    public void testOptionalColumnAtATimeReaderReadAsInt() throws Exception {
        final String counterField = "counter";
        final String timestampField = TIMESTAMP_FIELD;
        final String gaugeField = "gauge";
        int currentTimestamp = 17040672;
        int currentCounter = 10_000_000;

        var config = getTimeSeriesIndexWriterConfig(null, timestampField);
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {
            int[] gauge1Values = new int[] { 2, 4, 6, 8, 10, 12, 14, 16 };
            int numDocs = 256 + random().nextInt(8096);

            for (int i = 0; i < numDocs; i++) {
                var d = new Document();
                long timestamp = currentTimestamp;
                // Index sorting doesn't work with NumericDocValuesField:
                d.add(SortedNumericDocValuesField.indexedField(timestampField, timestamp));
                d.add(new SortedNumericDocValuesField(counterField, currentCounter));
                d.add(new SortedNumericDocValuesField(gaugeField, gauge1Values[i % gauge1Values.length]));

                iw.addDocument(d);
                if (i % 100 == 0) {
                    iw.commit();
                }
                if (i < numDocs - 1) {
                    currentTimestamp += 1000;
                    currentCounter++;
                }
            }
            iw.commit();
            var factory = TestBlock.factory();
            try (var reader = DirectoryReader.open(iw)) {
                int gaugeIndex = numDocs;
                for (var leaf : reader.leaves()) {
                    var timestampDV = getBaseDenseNumericValues(leaf.reader(), timestampField);
                    var counterDV = getBaseDenseNumericValues(leaf.reader(), counterField);
                    var gaugeDV = getBaseDenseNumericValues(leaf.reader(), gaugeField);
                    int maxDoc = leaf.reader().maxDoc();
                    for (int i = 0; i < maxDoc;) {
                        int size = Math.max(1, random().nextInt(0, maxDoc - i));
                        var docs = TestBlock.docs(IntStream.range(i, i + size).toArray());

                        {
                            // bulk loading timestamp:
                            var block = (TestBlock) timestampDV.tryRead(factory, docs, 0, random().nextBoolean(), null, true, false);
                            assertNotNull(block);
                            assertEquals(size, block.size());
                            for (int j = 0; j < block.size(); j++) {
                                int actualTimestamp = (int) block.get(j);
                                int expectedTimestamp = currentTimestamp;
                                assertEquals(expectedTimestamp, actualTimestamp);
                                currentTimestamp -= 1000;
                            }
                        }
                        {
                            // bulk loading counter field:
                            var block = (TestBlock) counterDV.tryRead(factory, docs, 0, random().nextBoolean(), null, true, false);
                            assertNotNull(block);
                            assertEquals(size, block.size());
                            for (int j = 0; j < block.size(); j++) {
                                int expectedCounter = currentCounter;
                                int actualCounter = (int) block.get(j);
                                assertEquals(expectedCounter, actualCounter);
                                currentCounter--;
                            }
                        }
                        {
                            // bulk loading gauge field:
                            var block = (TestBlock) gaugeDV.tryRead(factory, docs, 0, random().nextBoolean(), null, true, false);
                            assertNotNull(block);
                            assertEquals(size, block.size());
                            for (int j = 0; j < block.size(); j++) {
                                int actualGauge = (int) block.get(j);
                                int expectedGauge = gauge1Values[--gaugeIndex % gauge1Values.length];
                                assertEquals(expectedGauge, actualGauge);
                            }
                        }

                        i += size;
                    }
                }
            }
        }
    }

    public void testOptionalColumnAtATimeReaderBinary() throws Exception {
        final boolean useCustomBinaryFormat = randomBoolean();
        final String binaryFieldOne = "binary_1";
        final String binaryFieldTwo = "binary_2";

        var config = new IndexWriterConfig();
        config.setMergePolicy(new LogByteSizeMergePolicy());
        config.setCodec(getCodec());

        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {
            Set<String> binaryValues = new HashSet<>();
            int numDocs = 10_000 * randomIntBetween(2, 20);

            int numValues = randomIntBetween(8, 256);
            for (int i = 0; i < numValues; i++) {
                binaryValues.add(randomAlphaOfLength(between(128, 256)));
            }

            for (int i = 0; i < numDocs; i++) {
                var d = new Document();
                if (useCustomBinaryFormat) {
                    d.add(new CustomBinaryDocValuesField(binaryFieldOne, randomFrom(binaryValues).getBytes(StandardCharsets.UTF_8)));
                } else {
                    d.add(new BinaryDocValuesField(binaryFieldOne, new BytesRef(randomFrom(binaryValues))));
                }

                int valuesPerDoc = randomIntBetween(2, 8);
                Set<String> values = new HashSet<>();
                while (values.size() < valuesPerDoc) {
                    values.add(randomFrom(binaryValues));
                }
                CustomBinaryDocValuesField fieldTwo = null;
                for (String value : values) {
                    if (fieldTwo == null) {
                        fieldTwo = new CustomBinaryDocValuesField(binaryFieldTwo, value.getBytes(StandardCharsets.UTF_8));
                    } else {
                        fieldTwo.add(value.getBytes(StandardCharsets.UTF_8));
                    }
                }
                d.add(fieldTwo);

                iw.addDocument(d);
                if (i % 1000 == 0) {
                    iw.commit();
                }
            }
            iw.commit();
            var factory = TestBlock.factory();
            try (var reader = DirectoryReader.open(iw)) {
                for (var leaf : reader.leaves()) {
                    int maxDoc = leaf.reader().maxDoc();
                    var binaryDVField1 = getTSDBBinaryValues(leaf.reader(), binaryFieldOne);
                    // Randomize start doc, starting from a docid that is part of later blocks triggers:
                    // https://github.com/elastic/elasticsearch/issues/138750
                    var docs = TestBlock.docs(IntStream.range(between(0, maxDoc - 1), maxDoc).toArray());
                    var block = (TestBlock) binaryDVField1.tryRead(
                        factory,
                        docs,
                        0,
                        random().nextBoolean(),
                        null,
                        false,
                        useCustomBinaryFormat
                    );
                    assertNotNull(block);
                    assertTrue(block.size() > 0);
                    for (int j = 0; j < block.size(); j++) {
                        var actual = ((BytesRef) block.get(j)).utf8ToString();
                        assertTrue("actual [" + actual + "] not in generated values", binaryValues.contains(actual));
                    }

                    var binaryDVField2 = getTSDBBinaryValues(leaf.reader(), binaryFieldTwo);
                    block = (TestBlock) binaryDVField2.tryRead(factory, docs, 0, random().nextBoolean(), null, false, true);
                    for (int j = 0; j < Objects.requireNonNull(block).size(); j++) {
                        var values = (List<?>) block.get(j);
                        assertFalse(values.isEmpty());
                        for (Object value : values) {
                            var actual = ((BytesRef) value).utf8ToString();
                            assertTrue("actual [" + actual + "] not in generated values", binaryValues.contains(actual));
                        }
                    }
                }
            }
        }
    }

    public void testOptionalColumnAtATimeReaderWithSparseDocs() throws Exception {
        final String counterField = "counter";
        final String counterAsStringField = "counter_as_string";
        final String timestampField = TIMESTAMP_FIELD;
        String queryField = "query_field";
        String temperatureField = "temperature_field";
        final String binaryFixedField = "binary_variable";
        final String binaryVariableField = "binary_fixed";
        final int binaryFieldMaxLength = randomIntBetween(1, 20);
        boolean denseBinaryData = randomBoolean();

        long currentTimestamp = BASE_TIMESTAMP;
        long currentCounter = 10_000_000;

        var config = getTimeSeriesIndexWriterConfig(null, timestampField);
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {
            int numDocsPerQValue = 120;
            int numDocs = numDocsPerQValue * (1 + random().nextInt(40));
            Long[] temperatureValues = new Long[numDocs];
            BytesRef[] binaryFixed = new BytesRef[numDocs];
            BytesRef[] binaryVariable = new BytesRef[numDocs];
            long q = 1;
            for (int i = 1; i <= numDocs; i++) {
                var d = new Document();
                // Index sorting doesn't work with NumericDocValuesField:
                d.add(SortedNumericDocValuesField.indexedField(timestampField, currentTimestamp));
                currentTimestamp += 1000L;
                d.add(new SortedNumericDocValuesField(counterField, currentCounter));
                d.add(new SortedDocValuesField(counterAsStringField, new BytesRef(Long.toString(currentCounter))));
                d.add(new SortedNumericDocValuesField(queryField, q));

                if (denseBinaryData || random().nextBoolean()) {
                    binaryFixed[numDocs - i] = new BytesRef(randomAlphaOfLength(binaryFieldMaxLength));
                    d.add(new BinaryDocValuesField(binaryFixedField, binaryFixed[numDocs - i]));
                    binaryVariable[numDocs - i] = new BytesRef(randomAlphaOfLength(between(0, binaryFieldMaxLength)));
                    d.add(new BinaryDocValuesField(binaryVariableField, binaryVariable[numDocs - i]));
                }

                if (i % 120 == 0) {
                    q++;
                }
                if (random().nextBoolean()) {
                    long v = random().nextLong();
                    temperatureValues[numDocs - i] = v;
                    d.add(new NumericDocValuesField(temperatureField, v));
                }
                iw.addDocument(d);
                if (i % 100 == 0) {
                    iw.commit();
                }
                if (i < numDocs - 1) {
                    currentCounter++;
                }
            }
            iw.commit();

            // Now bulk reader from one big segment and use random offset:
            iw.forceMerge(1);
            var factory = TestBlock.factory();
            try (var reader = DirectoryReader.open(iw)) {
                assertEquals(1, reader.leaves().size());
                assertEquals(numDocs, reader.maxDoc());
                var leafReader = reader.leaves().getFirst().reader();

                for (int query = 1; query < q; query++) {
                    IndexSearcher searcher = new IndexSearcher(reader);
                    var topDocs = searcher.search(
                        SortedNumericDocValuesField.newSlowExactQuery(queryField, query),
                        numDocsPerQValue,
                        new Sort(SortField.FIELD_DOC),
                        false
                    );
                    assertEquals(numDocsPerQValue, topDocs.totalHits.value());
                    var timestampDV = getBaseDenseNumericValues(leafReader, timestampField);
                    long[] expectedTimestamps = new long[numDocsPerQValue];
                    var counterDV = getBaseDenseNumericValues(leafReader, counterField);
                    long[] expectedCounters = new long[numDocsPerQValue];
                    var counterAsStringDV = getBaseSortedDocValues(leafReader, counterAsStringField);
                    String[] expectedCounterAsStrings = new String[numDocsPerQValue];

                    int[] docIds = new int[numDocsPerQValue];
                    for (int i = 0; i < topDocs.scoreDocs.length; i++) {
                        var scoreDoc = topDocs.scoreDocs[i];
                        docIds[i] = scoreDoc.doc;

                        assertTrue(timestampDV.advanceExact(scoreDoc.doc));
                        expectedTimestamps[i] = timestampDV.longValue();

                        assertTrue(counterDV.advanceExact(scoreDoc.doc));
                        expectedCounters[i] = counterDV.longValue();

                        assertTrue(counterAsStringDV.advanceExact(scoreDoc.doc));
                        expectedCounterAsStrings[i] = counterAsStringDV.lookupOrd(counterAsStringDV.ordValue()).utf8ToString();
                    }

                    var docs = TestBlock.docs(docIds);
                    {
                        timestampDV = getBaseDenseNumericValues(leafReader, timestampField);
                        var block = (TestBlock) timestampDV.tryRead(factory, docs, 0, random().nextBoolean(), null, false, false);
                        assertNotNull(block);
                        assertEquals(numDocsPerQValue, block.size());
                        for (int j = 0; j < block.size(); j++) {
                            long actualTimestamp = (long) block.get(j);
                            long expectedTimestamp = expectedTimestamps[j];
                            assertEquals(expectedTimestamp, actualTimestamp);
                        }
                    }
                    {
                        counterDV = getBaseDenseNumericValues(leafReader, counterField);
                        var block = (TestBlock) counterDV.tryRead(factory, docs, 0, random().nextBoolean(), null, false, false);
                        assertNotNull(block);
                        assertEquals(numDocsPerQValue, block.size());
                        for (int j = 0; j < block.size(); j++) {
                            long actualCounter = (long) block.get(j);
                            long expectedCounter = expectedCounters[j];
                            assertEquals(expectedCounter, actualCounter);
                        }
                    }
                    {
                        counterAsStringDV = getBaseSortedDocValues(leafReader, counterAsStringField);
                        var block = (TestBlock) counterAsStringDV.tryRead(factory, docs, 0, random().nextBoolean(), null, false, false);
                        assertNotNull(block);
                        assertEquals(numDocsPerQValue, block.size());
                        for (int j = 0; j < block.size(); j++) {
                            var actualCounter = ((BytesRef) block.get(j)).utf8ToString();
                            var expectedCounter = expectedCounterAsStrings[j];
                            assertEquals(expectedCounter, actualCounter);
                        }
                    }
                }

                BlockLoader.Docs docs;
                {
                    int startIndex = ESTestCase.between(0, temperatureValues.length - 1);
                    int endIndex = ESTestCase.between(startIndex + 1, temperatureValues.length);
                    List<Integer> testDocs = new ArrayList<>();
                    for (int i = startIndex; i < endIndex; i++) {
                        if (temperatureValues[i] != null) {
                            testDocs.add(i);
                        }
                    }
                    if (testDocs.isEmpty() == false) {
                        NumericDocValues dv = leafReader.getNumericDocValues(temperatureField);
                        assertThat(dv, instanceOf(OptionalColumnAtATimeReader.class));
                        OptionalColumnAtATimeReader directReader = (OptionalColumnAtATimeReader) dv;
                        docs = TestBlock.docs(testDocs.stream().mapToInt(n -> n).toArray());
                        assertNull(directReader.tryRead(factory, docs, 0, false, null, false, false));
                        TestBlock block = (TestBlock) directReader.tryRead(factory, docs, 0, true, null, false, false);
                        assertNotNull(block);
                        for (int i = 0; i < testDocs.size(); i++) {
                            assertThat(block.get(i), equalTo(temperatureValues[testDocs.get(i)]));
                        }
                    }
                    if (testDocs.size() > 2) {
                        // currently bulk loading is disabled with gaps
                        testDocs.remove(ESTestCase.between(1, testDocs.size() - 2));
                        docs = TestBlock.docs(testDocs.stream().mapToInt(n -> n).toArray());
                        NumericDocValues dv = leafReader.getNumericDocValues(temperatureField);
                        OptionalColumnAtATimeReader directReader = (OptionalColumnAtATimeReader) dv;
                        assertNull(directReader.tryRead(factory, docs, 0, false, null, false, false));
                        assertNull(directReader.tryRead(factory, docs, 0, true, null, false, false));
                    }
                }

                {
                    // Bulk binary loader can only handle sparse queries over dense or sparse documents
                    List<Integer> testDocs = IntStream.range(0, numDocs - 1).filter(i -> randomBoolean()).boxed().toList();
                    docs = TestBlock.docs(testDocs.stream().mapToInt(n -> n).toArray());
                    if (testDocs.isEmpty() == false) {
                        if (denseBinaryData) {
                            {
                                var dv = getTSDBBinaryValues(leafReader, binaryFixedField);
                                var block = (TestBlock) dv.tryRead(factory, docs, 0, random().nextBoolean(), null, false, false);
                                assertNotNull(block);
                                for (int i = 0; i < testDocs.size(); i++) {
                                    assertThat(block.get(i), equalTo(binaryFixed[testDocs.get(i)]));
                                }
                            }
                            {
                                var dv = getTSDBBinaryValues(leafReader, binaryVariableField);
                                var block = (TestBlock) dv.tryRead(factory, docs, 0, random().nextBoolean(), null, false, false);
                                assertNotNull(block);
                                for (int i = 0; i < testDocs.size(); i++) {
                                    assertThat(block.get(i), equalTo(binaryVariable[testDocs.get(i)]));
                                }
                            }
                        } else {
                            {
                                var dv = getTSDBBinaryValues(leafReader, binaryFixedField);
                                var block = (TestBlock) dv.tryRead(factory, docs, 0, random().nextBoolean(), null, false, false);
                                assertNull(block);
                            }
                            {
                                var dv = getTSDBBinaryValues(leafReader, binaryVariableField);
                                var block = (TestBlock) dv.tryRead(factory, docs, 0, random().nextBoolean(), null, false, false);
                                assertNull(block);
                            }
                        }
                    }
                }
            }
        }
    }

    public void testEncodeRangeWithSortedSetPrimarySortField() throws Exception {
        String timestampField = TIMESTAMP_FIELD;
        String hostnameField = HOSTNAME_FIELD;
        long lowerBound = BASE_TIMESTAMP;

        var config = getTimeSeriesIndexWriterConfig(hostnameField, true, timestampField);
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {

            int numDocs = 512 + random().nextInt(512);
            int numHosts = numDocs / 20;

            for (int i = 0; i < numDocs; i++) {
                var d = new Document();
                int batchIndex = i / numHosts;
                {
                    String hostName = String.format(Locale.ROOT, "host-%03d", batchIndex);
                    d.add(new SortedSetDocValuesField(hostnameField, new BytesRef(hostName)));
                }
                {
                    String hostName = String.format(Locale.ROOT, "host-%03d", batchIndex + 1);
                    d.add(new SortedSetDocValuesField(hostnameField, new BytesRef(hostName)));
                }
                // Index sorting doesn't work with NumericDocValuesField:
                long timestamp = lowerBound + (1000L * i);
                d.add(new SortedNumericDocValuesField(timestampField, timestamp));
                iw.addDocument(d);
                if (i % 100 == 0) {
                    iw.commit();
                }
            }
            iw.commit();
            iw.forceMerge(1);

            try (var reader = DirectoryReader.open(iw)) {
                assertEquals(1, reader.leaves().size());
                assertEquals(numDocs, reader.maxDoc());
                var leaf = reader.leaves().getFirst().reader();
                var hostNameDV = leaf.getSortedSetDocValues(hostnameField);
                assertNotNull(hostNameDV);
                var timestampDV = DocValues.unwrapSingleton(leaf.getSortedNumericDocValues(timestampField));
                assertNotNull(timestampDV);
                for (int i = 0; i < numDocs; i++) {
                    assertEquals(i, hostNameDV.nextDoc());

                    int batchIndex = i / numHosts;
                    assertEquals(2, hostNameDV.docValueCount());

                    long firstOrd = hostNameDV.nextOrd();
                    assertEquals(batchIndex, firstOrd);
                    String expectedFirstHostName = String.format(Locale.ROOT, "host-%03d", batchIndex);
                    String actualFirstHostName = hostNameDV.lookupOrd(firstOrd).utf8ToString();
                    assertEquals(expectedFirstHostName, actualFirstHostName);

                    batchIndex++;
                    long secondOrd = hostNameDV.nextOrd();
                    assertEquals(batchIndex, secondOrd);
                    String expectedSecondHostName = String.format(Locale.ROOT, "host-%03d", batchIndex);
                    String actualSecondHostName = hostNameDV.lookupOrd(secondOrd).utf8ToString();
                    assertEquals(expectedSecondHostName, actualSecondHostName);

                    assertEquals(i, timestampDV.nextDoc());
                    long timestamp = timestampDV.longValue();
                    long upperBound = lowerBound + (1000L * numDocs);
                    assertTrue(
                        "unexpected timestamp [" + timestamp + "], expected between [" + lowerBound + "] and [" + upperBound + "]",
                        timestamp >= lowerBound && timestamp < upperBound
                    );
                }
            }
        }
    }

    public void testTryReadReturnsNullWithMayContainDuplicates() throws Exception {
        final String timestampField = TIMESTAMP_FIELD;
        final String denseNumericField = "dense_numeric";
        final String binaryFixedField = "binary_fixed";
        final String binaryVariableField = "binary_variable";
        final String sortedField = "sorted_field";
        final int binaryFixedLength = randomIntBetween(1, 20);
        final int binaryVariableMaxLength = randomIntBetween(1, 20);
        long currentTimestamp = BASE_TIMESTAMP;

        var config = getTimeSeriesIndexWriterConfig(null, timestampField);
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {
            int numDocs = 256 + random().nextInt(256);

            for (int i = 0; i < numDocs; i++) {
                var d = new Document();
                d.add(SortedNumericDocValuesField.indexedField(timestampField, currentTimestamp));
                d.add(new SortedNumericDocValuesField(denseNumericField, random().nextLong()));
                d.add(new BinaryDocValuesField(binaryFixedField, new BytesRef(randomAlphaOfLength(binaryFixedLength))));
                d.add(new BinaryDocValuesField(binaryVariableField, new BytesRef(randomAlphaOfLengthBetween(0, binaryVariableMaxLength))));
                d.add(new SortedDocValuesField(sortedField, new BytesRef(randomAlphaOfLengthBetween(1, 10))));
                iw.addDocument(d);
                currentTimestamp += 1000L;
            }
            iw.commit();
            iw.forceMerge(1);

            var factory = TestBlock.factory();
            try (var reader = DirectoryReader.open(iw)) {
                assertEquals(1, reader.leaves().size());
                var leafReader = reader.leaves().getFirst().reader();
                int maxDoc = leafReader.maxDoc();
                var docs = TestBlock.docs(IntStream.range(0, maxDoc).toArray());
                var docsWithDups = TestBlock.docs(
                    IntStream.concat(IntStream.range(0, maxDoc), IntStream.of(between(0, maxDoc - 1))).sorted().toArray()
                );

                {
                    // Dense numeric
                    var dv = getBaseDenseNumericValues(leafReader, denseNumericField);
                    assertNotNull(dv.tryRead(factory, docs, 0, false, null, false, false));
                    dv = getBaseDenseNumericValues(leafReader, denseNumericField);
                    assertNull(dv.tryRead(factory, docsWithDups, 0, false, null, false, false));
                }
                {
                    // Dense binary fixed-length
                    var dv = getTSDBBinaryValues(leafReader, binaryFixedField);
                    assertNotNull(dv.tryRead(factory, docs, 0, false, null, false, false));
                    dv = getTSDBBinaryValues(leafReader, binaryFixedField);
                    assertNull(dv.tryRead(factory, docsWithDups, 0, false, null, false, false));
                }
                {
                    // Dense binary variable-length
                    var dv = getTSDBBinaryValues(leafReader, binaryVariableField);
                    assertNotNull(dv.tryRead(factory, docs, 0, false, null, false, false));
                    dv = getTSDBBinaryValues(leafReader, binaryVariableField);
                    assertNull(dv.tryRead(factory, docsWithDups, 0, false, null, false, false));
                }
                {
                    // Sorted doc values
                    var dv = getBaseSortedDocValues(leafReader, sortedField);
                    assertNotNull(dv.tryRead(factory, docs, 0, false, null, false, false));
                    dv = getBaseSortedDocValues(leafReader, sortedField);
                    assertNull(dv.tryRead(factory, docsWithDups, 0, false, null, false, false));
                }
            }
        }
    }

    public void testDocIDEndRun() throws IOException {
        String timestampField = TIMESTAMP_FIELD;
        String hostnameField = HOSTNAME_FIELD;

        var config = getTimeSeriesIndexWriterConfig(hostnameField, timestampField);
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {
            long counter1 = 0;

            long[] gauge2Values = new long[] { -2, -4, -6, -8, -10, -12, -14, -16 };
            String[] tags = new String[] { "tag_1", "tag_2", "tag_3", "tag_4", "tag_5", "tag_6", "tag_7", "tag_8" };

            // IndexedDISI stores ids in blocks of 4096. To test sparse end runs, we want a mixture of
            // dense and sparse blocks, so we need the gap frequency to be larger than
            // this value, but smaller than two blocks, and to index at least three blocks
            int gap_frequency = 4500 + random().nextInt(2048);
            int numDocs = 10000 + random().nextInt(10000);
            int numHosts = numDocs / 20;

            for (int i = 0; i < numDocs; i++) {
                var d = new Document();

                int batchIndex = i / numHosts;
                String hostName = String.format(Locale.ROOT, "host-%03d", batchIndex);
                long timestamp = BASE_TIMESTAMP + (1000L * i);

                d.add(new SortedDocValuesField(hostnameField, new BytesRef(hostName)));
                // Index sorting doesn't work with NumericDocValuesField:
                d.add(new SortedNumericDocValuesField(timestampField, timestamp));
                d.add(new NumericDocValuesField("counter", counter1++));
                if (i % gap_frequency != 0) {
                    d.add(new NumericDocValuesField("sparse_counter", counter1));
                }

                int numGauge2 = 1 + random().nextInt(8);
                for (int j = 0; j < numGauge2; j++) {
                    long gauge2Value = gauge2Values[(i + j) % gauge2Values.length];
                    d.add(new SortedNumericDocValuesField("gauge", gauge2Value));
                    if (i % gap_frequency != 0) {
                        d.add(new SortedNumericDocValuesField("sparse_gauge", gauge2Value));
                    }
                }

                d.add(new SortedDocValuesField("tag", new BytesRef(randomFrom(tags))));
                if (i % gap_frequency != 0) {
                    d.add(new SortedDocValuesField("sparse_tag", new BytesRef(randomFrom(tags))));
                }

                int numTags = 1 + random().nextInt(8);
                for (int j = 0; j < numTags; j++) {
                    d.add(new SortedSetDocValuesField("tags", new BytesRef(tags[(i + j) % tags.length])));
                    if (i % gap_frequency != 0) {
                        d.add(new SortedSetDocValuesField("sparse_tags", new BytesRef(tags[(i + j) % tags.length])));
                    }
                }

                d.add(new BinaryDocValuesField("tags_as_bytes", new BytesRef(tags[i % tags.length])));
                if (i % gap_frequency != 0) {
                    d.add(new BinaryDocValuesField("sparse_tags_as_bytes", new BytesRef(tags[i % tags.length])));
                }

                iw.addDocument(d);
                if (i % 100 == 0) {
                    iw.commit();
                }
            }
            iw.commit();

            iw.forceMerge(1);

            try (var reader = DirectoryReader.open(iw)) {
                assertEquals(1, reader.leaves().size());
                assertEquals(numDocs, reader.maxDoc());
                var leaf = reader.leaves().getFirst().reader();
                var hostNameDV = leaf.getSortedDocValues(hostnameField);
                assertNotNull(hostNameDV);
                validateRunEnd(hostNameDV);
                var timestampDV = DocValues.unwrapSingleton(leaf.getSortedNumericDocValues(timestampField));
                assertNotNull(timestampDV);
                validateRunEnd(timestampDV);
                var counterOneDV = leaf.getNumericDocValues("counter");
                assertNotNull(counterOneDV);
                validateRunEnd(counterOneDV);
                var sparseCounter = leaf.getNumericDocValues("sparse_counter");
                assertNotNull(sparseCounter);
                validateRunEnd(sparseCounter);
                var gaugeOneDV = leaf.getSortedNumericDocValues("gauge");
                assertNotNull(gaugeOneDV);
                validateRunEnd(gaugeOneDV);
                var sparseGaugeDV = leaf.getSortedNumericDocValues("sparse_gauge");
                assertNotNull(sparseGaugeDV);
                validateRunEnd(sparseGaugeDV);
                var tagDV = leaf.getSortedDocValues("tag");
                assertNotNull(tagDV);
                validateRunEnd(tagDV);
                var sparseTagDV = leaf.getSortedDocValues("sparse_tag");
                assertNotNull(sparseTagDV);
                validateRunEnd(sparseTagDV);
                var tagsDV = leaf.getSortedSetDocValues("tags");
                assertNotNull(tagsDV);
                validateRunEnd(tagsDV);
                var sparseTagsDV = leaf.getSortedSetDocValues("sparse_tags");
                assertNotNull(sparseTagsDV);
                validateRunEnd(sparseTagsDV);
                var tagBytesDV = leaf.getBinaryDocValues("tags_as_bytes");
                assertNotNull(tagBytesDV);
                validateRunEnd(tagBytesDV);
                var sparseTagBytesDV = leaf.getBinaryDocValues("sparse_tags_as_bytes");
                assertNotNull(sparseTagBytesDV);
                validateRunEnd(sparseTagBytesDV);
            }
        }
    }

    private void validateRunEnd(DocIdSetIterator iterator) throws IOException {
        int runCount = 0;
        while (iterator.nextDoc() != DocIdSetIterator.NO_MORE_DOCS) {
            int runLength = iterator.docIDRunEnd() - iterator.docID() - 1;
            if (runLength > 1) {
                runCount++;
                for (int i = 0; i < runLength; i++) {
                    int expected = iterator.docID() + 1;
                    assertEquals(expected, iterator.advance(expected));
                }
            }
        }
        assertTrue("Expected docid runs of greater than 1", runCount > 0);
    }

    abstract static class BytesRefBuilderStub implements BlockLoader.BytesRefBuilder {
        @Override
        public BlockLoader.BytesRefBuilder appendBytesReference(BytesReference value) {
            throw new UnsupportedOperationException();
        }

        @Override
        public BlockLoader.BytesRefBuilder appendBytesRef(BytesRef value) {
            return this;
        }

        @Override
        public BlockLoader.Block build() {
            throw new UnsupportedOperationException();
        }

        @Override
        public BlockLoader.Builder appendNull() {
            return this;
        }

        @Override
        public BlockLoader.Builder beginPositionEntry() {
            return this;
        }

        @Override
        public BlockLoader.Builder endPositionEntry() {
            return this;
        }

        @Override
        public void close() {}
    }

    /**
     * Drives the ordinal-range layout of a sorted field that is the primary index sort. Every iteration draws
     * a new {@code minDocsPerOrdinalForRangeEncoding} threshold, spanning always-range, sometimes-range and
     * never-range, and indexes into the same directory with random flushes, deletes and force merges. Docs
     * without the field are mixed in, so both the dense and sparse readers are hit. Each leaf is then checked
     * sequentially and with random {@code advanceExact} jumps against a numeric shadow of the ordinal.
     *
     * <p>The first iteration pins the threshold to 1. The writer selects the ordinal-range layout for the
     * primary sort field when the segment has more than one document and every document with the field has
     * exactly one value, which a threshold of 1 makes true for every segment here, so the read phase can
     * assert that the layout was actually selected rather than relying on the random thresholds to reach it.
     *
     * @param formatForThreshold builds the format under test for the given
     *                           {@code minDocsPerOrdinalForRangeEncoding}
     */
    protected void doTestEncodeOrdinalRange(IntFunction<DocValuesFormat> formatForThreshold) throws IOException {
        try (var dir = newDirectory()) {
            int iters = between(5, 20);
            for (int iter = 0; iter < iters; iter++) {
                var config = new IndexWriterConfig();
                String hostNameField = "host.name";
                String hostIdField = "host.id";
                config.setIndexSort(new Sort(new SortField(hostNameField, SortField.Type.STRING, false)));
                final int minDocsPerOrdinalForRangeEncoding;
                if (iter == 0) {
                    minDocsPerOrdinalForRangeEncoding = 1;
                } else {
                    int thresholdRange = random().nextInt(3);
                    if (thresholdRange == 0) {
                        minDocsPerOrdinalForRangeEncoding = between(1, 5);
                    } else if (thresholdRange == 1) {
                        minDocsPerOrdinalForRangeEncoding = between(5, 20);
                    } else {
                        minDocsPerOrdinalForRangeEncoding = Integer.MAX_VALUE;
                    }
                }
                config.setCodec(TestUtil.alwaysDocValuesFormat(formatForThreshold.apply(minDocsPerOrdinalForRangeEncoding)));
                try (IndexWriter writer = new IndexWriter(dir, config)) {
                    int numDocs = between(50, 500);
                    for (int d = 0; d < numDocs; d++) {
                        Document doc = new Document();
                        int hostId = random().nextInt(100);
                        if (random().nextInt(100) <= 10) {
                            writer.deleteDocuments(LongPoint.newExactQuery(hostIdField, hostId));
                        } else {
                            String hostName = String.format(Locale.ROOT, "host-%02d", hostId);
                            doc.add(new LongPoint("host.id", hostId));
                            doc.add(new SortedDocValuesField(hostNameField, new BytesRef(hostName)));
                            doc.add(new NumericDocValuesField(hostIdField, hostId));
                            writer.addDocument(doc);
                        }

                        if (random().nextInt(100) <= 5) {
                            Document dummy = new Document();
                            dummy.add(new SortedDocValuesField("dummy", new BytesRef("dummy")));
                            writer.addDocument(dummy);
                        }
                        if (random().nextInt(100) <= 10) {
                            writer.flush();
                        }
                        if (random().nextInt(100) <= 5) {
                            writer.forceMerge(between(1, 10));
                        }
                    }
                }
                try (DirectoryReader reader = DirectoryReader.open(dir)) {
                    int rangeEncodedLeaves = 0;
                    for (LeafReaderContext leaf : reader.leaves()) {
                        // sequential
                        NumericDocValues hostIdDv = leaf.reader().getNumericDocValues(hostIdField);
                        SortedDocValues hostNameDv = leaf.reader().getSortedDocValues(hostNameField);
                        if (hostIdDv == null) {
                            assertNull(hostNameDv);
                            continue;
                        }
                        if (isRangeEncoded(hostNameDv)) {
                            rangeEncodedLeaves++;
                        } else if (iter == 0 && leaf.reader().maxDoc() > 1 && hostNameDv.getValueCount() > 1) {
                            // a field with a single value is written as a single ordinal, whatever the threshold
                            fail(
                                "a threshold of 1 must select the ordinal-range layout for a segment with more than one document "
                                    + "and more than one value"
                            );
                        }
                        {
                            int docId;
                            while ((docId = hostIdDv.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
                                assertTrue(hostNameDv.advanceExact(docId));
                                String hostName = hostNameDv.lookupOrd(hostNameDv.ordValue()).utf8ToString();
                                String expectedHostName = String.format(Locale.ROOT, "host-%02d", hostIdDv.longValue());
                                assertThat(hostName, equalTo(expectedHostName));
                            }
                        }
                        int checkIters = between(1, 20);
                        int nextDoc = 0;
                        for (int n = 0; n < checkIters; n++) {
                            if (nextDoc >= leaf.reader().maxDoc()) {
                                nextDoc = 0;
                            }
                            nextDoc = nextDoc + random().nextInt(leaf.reader().maxDoc() - nextDoc);
                            if (hostIdDv.docID() == DocIdSetIterator.NO_MORE_DOCS || nextDoc > hostIdDv.docID()) {
                                hostIdDv = leaf.reader().getNumericDocValues(hostIdField);
                                hostNameDv = leaf.reader().getSortedDocValues(hostNameField);
                            }
                            if (hostIdDv.advanceExact(nextDoc)) {
                                assertTrue(hostNameDv.advanceExact(nextDoc));
                                String hostName = hostNameDv.lookupOrd(hostNameDv.ordValue()).utf8ToString();
                                String expectedHostName = String.format(Locale.ROOT, "host-%02d", hostIdDv.longValue());
                                assertThat(hostName, equalTo(expectedHostName));
                            } else {
                                assertFalse(hostNameDv.advanceExact(nextDoc));
                            }
                        }
                    }
                    if (iter == 0) {
                        assertThat("no segment used the ordinal-range layout", rangeEncodedLeaves, greaterThan(0));
                    }
                }
            }
        }
    }

    private static boolean isRangeEncoded(SortedDocValues sorted) {
        return ((BaseSortedDocValues) sorted).isRangeEncodedForTesting();
    }

    protected void doTestAddIndices(List<DocValuesFormat> sourceFormats) throws IOException {
        Supplier<IndexWriterConfig> indexConfigWithRandomDVFormat = () -> {
            IndexWriterConfig config = getTimeSeriesIndexWriterConfig(HOSTNAME_FIELD, TIMESTAMP_FIELD);
            DocValuesFormat dvFormat = randomFrom(sourceFormats);
            config.setCodec(new Elasticsearch900Lucene101Codec() {
                @Override
                public DocValuesFormat getDocValuesFormatForField(String field) {
                    return dvFormat;
                }
            });
            return config;
        };
        var allNumericFields = IntStream.range(0, ESTestCase.between(1, 10)).mapToObj(n -> "numeric_" + n).toList();
        var allSortedNumericFields = IntStream.range(0, ESTestCase.between(1, 10)).mapToObj(n -> "sorted_numeric_" + n).toList();
        var allSortedFields = IntStream.range(0, ESTestCase.between(1, 10)).mapToObj(n -> "sorted_" + n).toList();
        var allSortedSetFields = IntStream.range(0, ESTestCase.between(1, 10)).mapToObj(n -> "sorted_set" + n).toList();
        var allBinaryFields = IntStream.range(0, ESTestCase.between(1, 10)).mapToObj(n -> "binary_" + n).toList();
        try (var source1 = newDirectory(); var source2 = newDirectory(); var singleDir = newDirectory(); var mergeDir = newDirectory()) {
            try (
                var writer1 = new IndexWriter(source1, indexConfigWithRandomDVFormat.get());
                var writer2 = new IndexWriter(source2, indexConfigWithRandomDVFormat.get());
                var singleWriter = new IndexWriter(singleDir, indexConfigWithRandomDVFormat.get())
            ) {
                int numDocs = 1 + random().nextInt(1_000);
                long timestamp = random().nextLong(1000_000L);
                for (int i = 0; i < numDocs; i++) {
                    List<IndexableField> fields = new ArrayList<>();
                    String hostName = String.format(Locale.ROOT, "host-%d", random().nextInt(5));
                    timestamp += 1 + random().nextInt(1_000);
                    fields.add(new SortedDocValuesField(HOSTNAME_FIELD, new BytesRef(hostName)));
                    fields.add(new SortedNumericDocValuesField(TIMESTAMP_FIELD, timestamp));
                    for (String f : ESTestCase.randomSubsetOf(allNumericFields)) {
                        fields.add(new NumericDocValuesField(f, random().nextLong(1000L)));
                    }
                    for (String field : ESTestCase.randomSubsetOf(allSortedNumericFields)) {
                        int valueCount = 1 + random().nextInt(3);
                        for (int v = 0; v < valueCount; v++) {
                            fields.add(new SortedNumericDocValuesField(field, random().nextLong(1000L)));
                        }
                    }
                    for (String field : ESTestCase.randomSubsetOf(allSortedFields)) {
                        fields.add(new SortedDocValuesField(field, new BytesRef("s" + random().nextInt(100))));
                    }
                    for (String field : ESTestCase.randomSubsetOf(allSortedSetFields)) {
                        int valueCount = 1 + random().nextInt(3);
                        for (int v = 0; v < valueCount; v++) {
                            fields.add(new SortedSetDocValuesField(field, new BytesRef("ss" + random().nextInt(100))));
                        }
                    }
                    for (String field : ESTestCase.randomSubsetOf(allBinaryFields)) {
                        fields.add(new BinaryDocValuesField(field, new BytesRef("b" + random().nextInt(100))));
                    }
                    for (IndexWriter writer : List.of(ESTestCase.randomFrom(writer1, writer2), singleWriter)) {
                        Randomness.shuffle(fields);
                        writer.addDocument(fields);
                        if (random().nextInt(100) <= 5) {
                            writer.commit();
                        }
                    }
                }
                if (random().nextBoolean()) {
                    writer1.forceMerge(1);
                }
                if (random().nextBoolean()) {
                    writer2.forceMerge(1);
                }
                singleWriter.commit();
                singleWriter.forceMerge(1);
            }
            try (var mergeWriter = new IndexWriter(mergeDir, getTimeSeriesIndexWriterConfig(HOSTNAME_FIELD, TIMESTAMP_FIELD))) {
                mergeWriter.addIndexes(source1, source2);
                mergeWriter.forceMerge(1);
            }
            try (var reader1 = DirectoryReader.open(singleDir); var reader2 = DirectoryReader.open(mergeDir)) {
                assertEquals(reader1.maxDoc(), reader2.maxDoc());
                assertEquals(1, reader1.leaves().size());
                assertEquals(1, reader2.leaves().size());
                for (int i = 0; i < reader1.leaves().size(); i++) {
                    LeafReader leaf1 = reader1.leaves().get(i).reader();
                    LeafReader leaf2 = reader2.leaves().get(i).reader();
                    for (String f : CollectionUtils.appendToCopy(allSortedNumericFields, TIMESTAMP_FIELD)) {
                        var dv1 = leaf1.getNumericDocValues(f);
                        var dv2 = leaf2.getNumericDocValues(f);
                        if (dv1 == null) {
                            assertNull(dv2);
                            continue;
                        }
                        assertNotNull(dv2);
                        while (dv1.nextDoc() != NumericDocValues.NO_MORE_DOCS) {
                            assertNotEquals(NumericDocValues.NO_MORE_DOCS, dv2.nextDoc());
                            assertEquals(dv1.docID(), dv2.docID());
                            assertEquals(dv1.longValue(), dv2.longValue());
                        }
                        assertEquals(NumericDocValues.NO_MORE_DOCS, dv2.nextDoc());
                    }
                    for (String f : CollectionUtils.appendToCopy(allSortedNumericFields, TIMESTAMP_FIELD)) {
                        var dv1 = leaf1.getSortedNumericDocValues(f);
                        var dv2 = leaf2.getSortedNumericDocValues(f);
                        if (dv1 == null) {
                            assertNull(dv2);
                            continue;
                        }
                        assertNotNull(dv2);
                        while (dv1.nextDoc() != NumericDocValues.NO_MORE_DOCS) {
                            assertNotEquals(NumericDocValues.NO_MORE_DOCS, dv2.nextDoc());
                            assertEquals(dv1.docID(), dv2.docID());
                            assertEquals(dv1.docValueCount(), dv2.docValueCount());
                            for (int v = 0; v < dv1.docValueCount(); v++) {
                                assertEquals(dv1.nextValue(), dv2.nextValue());
                            }
                        }
                        assertEquals(NumericDocValues.NO_MORE_DOCS, dv2.nextDoc());
                    }
                    for (String f : CollectionUtils.appendToCopy(allSortedFields, HOSTNAME_FIELD)) {
                        var dv1 = leaf1.getSortedDocValues(f);
                        var dv2 = leaf2.getSortedDocValues(f);
                        if (dv1 == null) {
                            assertNull(dv2);
                            continue;
                        }
                        assertNotNull(dv2);
                        while (dv1.nextDoc() != SortedDocValues.NO_MORE_DOCS) {
                            assertNotEquals(SortedDocValues.NO_MORE_DOCS, dv2.nextDoc());
                            assertEquals(dv1.docID(), dv2.docID());
                            assertEquals(dv1.lookupOrd(dv1.ordValue()), dv2.lookupOrd(dv2.ordValue()));
                        }
                        assertEquals(NumericDocValues.NO_MORE_DOCS, dv2.nextDoc());
                    }
                    for (String f : allSortedSetFields) {
                        var dv1 = leaf1.getSortedSetDocValues(f);
                        var dv2 = leaf2.getSortedSetDocValues(f);
                        if (dv1 == null) {
                            assertNull(dv2);
                            continue;
                        }
                        assertNotNull(dv2);
                        while (dv1.nextDoc() != SortedDocValues.NO_MORE_DOCS) {
                            assertNotEquals(SortedDocValues.NO_MORE_DOCS, dv2.nextDoc());
                            assertEquals(dv1.docID(), dv2.docID());
                            assertEquals(dv1.docValueCount(), dv2.docValueCount());
                            for (int v = 0; v < dv1.docValueCount(); v++) {
                                assertEquals(dv1.lookupOrd(dv1.nextOrd()), dv2.lookupOrd(dv2.nextOrd()));
                            }
                        }
                        assertEquals(NumericDocValues.NO_MORE_DOCS, dv2.nextDoc());
                    }
                    for (String f : allBinaryFields) {
                        var dv1 = leaf1.getBinaryDocValues(f);
                        var dv2 = leaf2.getBinaryDocValues(f);
                        if (dv1 == null) {
                            assertNull(dv2);
                            continue;
                        }
                        assertNotNull(dv2);
                        while (dv1.nextDoc() != SortedDocValues.NO_MORE_DOCS) {
                            assertNotEquals(SortedDocValues.NO_MORE_DOCS, dv2.nextDoc());
                            assertEquals(dv1.docID(), dv2.docID());
                            assertEquals(dv1.binaryValue(), dv2.binaryValue());
                        }
                        assertEquals(NumericDocValues.NO_MORE_DOCS, dv2.nextDoc());
                    }
                }
            }
        }
    }

    public void testRandomDenseNumericIntoBitSet() throws IOException {
        doTestRandomIntoBitSet(
            doc -> doc.add(new NumericDocValuesField("num", random().nextLong())),
            reader -> reader.getNumericDocValues("num"),
            () -> true
        );
    }

    public void testRangeIntoBitSet() throws IOException {
        doTestRangeIntoBitSet(false);
    }

    public void testRangeIntoBitSetWithSkipper() throws IOException {
        doTestRangeIntoBitSet(true);
    }

    private void doTestRangeIntoBitSet(boolean indexed) throws IOException {
        final String field = "dense_value";
        int numDocs = randomIntBetween(1, 4096 * 4);
        long currentTimestamp = BASE_TIMESTAMP;

        List<Long> values = new ArrayList<>();
        var config = getTimeSeriesIndexWriterConfig(null, TIMESTAMP_FIELD);
        if (randomBoolean()) {
            config.setIndexSort(
                new Sort(
                    new SortedNumericSortField(field, SortField.Type.LONG, false),
                    new SortedNumericSortField(TIMESTAMP_FIELD, SortField.Type.LONG, true)
                )
            );
        }
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {
            for (int i = 0; i < numDocs; i++) {
                var d = new Document();
                d.add(SortedNumericDocValuesField.indexedField(TIMESTAMP_FIELD, currentTimestamp));
                long v = randomLongBetween(Long.MIN_VALUE + 1, Long.MAX_VALUE - 1);
                values.add(v);
                d.add(indexed ? SortedNumericDocValuesField.indexedField(field, v) : new SortedNumericDocValuesField(field, v));
                currentTimestamp += 1000L;
                iw.addDocument(d);
                if (i % 256 == 0) {
                    iw.commit();
                }
            }
            iw.forceMerge(1);

            long maxValue = Collections.max(values);
            long sampleValue = randomFrom(values);

            try (var reader = DirectoryReader.open(iw)) {
                assertEquals(1, reader.leaves().size());
                var leafReader = reader.leaves().getFirst().reader();
                if (indexed) {
                    assertNotNull(leafReader.getDocValuesSkipper(field));
                }
                var searcher = new IndexSearcher(reader);
                assertRangeIntoBitSet(leafReader, field, numDocs, sampleValue, sampleValue); // exact match
                assertRangeQuerySearcher(leafReader, field, searcher, numDocs, sampleValue, sampleValue);
                assertRangeIntoBitSet(leafReader, field, numDocs, maxValue + 1, Long.MAX_VALUE); // empty
                assertRangeQuerySearcher(leafReader, field, searcher, numDocs, maxValue + 1, Long.MAX_VALUE);

                for (int i = 0; i < 5; i++) {
                    long a = randomLong();
                    long b = randomLong();
                    long lower = Math.min(a, b);
                    long upper = Math.max(a, b);
                    assertRangeIntoBitSet(leafReader, field, numDocs, lower, upper);
                    assertRangeQuerySearcher(leafReader, field, searcher, numDocs, lower, upper);
                }
            }
        }
    }

    public void testRangeIntoBitSetRecomputesMatchesForCachedBlock() throws IOException {
        final String field = "dense_value";
        final int numDocs = 32;
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, getTimeSeriesIndexWriterConfig(null, TIMESTAMP_FIELD))) {
            for (int i = 0; i < numDocs; i++) {
                var d = new Document();
                d.add(SortedNumericDocValuesField.indexedField(TIMESTAMP_FIELD, BASE_TIMESTAMP + i));
                d.add(new SortedNumericDocValuesField(field, i - 16L));
                iw.addDocument(d);
            }
            iw.forceMerge(1);

            try (var reader = DirectoryReader.open(iw)) {
                var leafReader = reader.leaves().getFirst().reader();
                var values = getBaseDenseNumericValues(leafReader, field);
                var matches = new FixedBitSet(numDocs);
                values.rangeIntoBitSet(0, 16, -8L, 8L, matches, 0);
                values.rangeIntoBitSet(16, numDocs, -16L, -9L, matches, 0);

                var expectedValues = getBaseDenseNumericValues(leafReader, field);
                for (int doc = 0; doc < numDocs; doc++) {
                    assertTrue(expectedValues.advanceExact(doc));
                    long value = expectedValues.longValue();
                    boolean expected = doc < 16 ? value >= -8L && value <= 8L : value >= -16L && value <= -9L;
                    assertEquals("doc=" + doc, expected, matches.get(doc));
                }
            }
        }
    }

    public void testRangeIntoBitSetInterleavesWithIteratorMethods() throws IOException {
        final String field = "dense_value";
        final int numDocs = 5000;
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, getTimeSeriesIndexWriterConfig(null, TIMESTAMP_FIELD))) {
            for (int i = 0; i < numDocs; i++) {
                var d = new Document();
                d.add(SortedNumericDocValuesField.indexedField(TIMESTAMP_FIELD, BASE_TIMESTAMP - i));
                d.add(new SortedNumericDocValuesField(field, randomLongBetween(-100L, 100L)));
                iw.addDocument(d);
            }
            iw.forceMerge(1);

            try (var reader = DirectoryReader.open(iw)) {
                var leafReader = reader.leaves().getFirst().reader();
                long[] expectedValues = readSingleValued(leafReader, field, numDocs);
                var values = getBaseDenseNumericValues(leafReader, field);

                assertTrue(values.advanceExact(7));
                assertEquals(expectedValues[7], values.longValue());

                var matches = new FixedBitSet(numDocs);
                values.rangeIntoBitSet(7, 1000, -50L, 50L, matches, 0);
                assertRangeBits(expectedValues, matches, 7, 1000, -50L, 50L);

                assertEquals(1000, values.advance(1000));
                assertEquals(expectedValues[1000], values.longValue());
                assertEquals(numDocs, values.docIDRunEnd());

                var docsWithValues = new FixedBitSet(numDocs);
                values.intoBitSet(1500, docsWithValues, 0);
                assertEquals(1500, values.docID());
                assertEquals(500, docsWithValues.cardinality());
                assertEquals(1000, docsWithValues.nextSetBit(0));
                assertEquals(1499, docsWithValues.prevSetBit(numDocs - 1));

                values.rangeIntoBitSet(1500, 4500, -10L, 10L, matches, 0);
                assertRangeBits(expectedValues, matches, 1500, 4500, -10L, 10L);

                assertEquals(4500, values.advance(4500));
                assertEquals(expectedValues[4500], values.longValue());
                assertEquals(numDocs, values.docIDRunEnd());
            }
        }
    }

    public void testRangeIntoBitSetWithLuceneIteratorMethods() throws IOException {
        final String field = "dense_value";
        // Lucene's default doc-values skip interval. Complete intervals force YES, MAYBE, and NO blocks for the range [1, 1].
        final int skipBlockSize = 4096;
        final int trailingDocs = randomIntBetween(1, skipBlockSize - 1);
        final int numDocs = 3 * skipBlockSize + trailingDocs;
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, getTimeSeriesIndexWriterConfig(null, TIMESTAMP_FIELD))) {
            for (int i = 0; i < numDocs; i++) {
                var d = new Document();
                d.add(SortedNumericDocValuesField.indexedField(TIMESTAMP_FIELD, BASE_TIMESTAMP - i));
                final long value;
                if (i < skipBlockSize) {
                    // YES block
                    value = 1L;
                } else if (i < 2 * skipBlockSize) {
                    // MAYBE block
                    value = i % 2 == 0 ? 1L : 2L;
                } else if (i < 3 * skipBlockSize) {
                    // NO block
                    value = 2L;
                } else {
                    // Partial YES block
                    value = 1L;
                }
                d.add(SortedNumericDocValuesField.indexedField(field, value));
                iw.addDocument(d);
            }
            iw.forceMerge(1);

            try (var reader = DirectoryReader.open(iw)) {
                var leafReader = reader.leaves().getFirst().reader();
                assertNotNull(leafReader.getDocValuesSkipper(field));
                Set<Integer> expected = matchingDocs(leafReader, field, 1L, 1L);
                assertLuceneRangeIterator(leafReader, field, expected, 0);
                int offset = randomIntBetween(1, skipBlockSize - 1);
                assertLuceneRangeIterator(leafReader, field, expected, offset);
            }
        }
    }

    public void testRangeIntoBitSetFinalPartialBlock() throws IOException {
        final String field = "dense_value";
        final int numDocs = 130;
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, getTimeSeriesIndexWriterConfig(null, TIMESTAMP_FIELD))) {
            for (int i = 0; i < numDocs; i++) {
                var d = new Document();
                d.add(SortedNumericDocValuesField.indexedField(TIMESTAMP_FIELD, BASE_TIMESTAMP + i));
                long value = randomLong();
                d.add(new SortedNumericDocValuesField(field, value));
                iw.addDocument(d);
            }
            iw.forceMerge(1);

            try (var reader = DirectoryReader.open(iw)) {
                var leafReader = reader.leaves().getFirst().reader();
                final int fromDoc = 129;
                final int offset = 127;
                final int upTo = 512;
                var matches = new FixedBitSet(upTo - offset);
                getBaseDenseNumericValues(leafReader, field).rangeIntoBitSet(
                    fromDoc,
                    upTo,
                    Long.MIN_VALUE,
                    Long.MAX_VALUE,
                    matches,
                    offset
                );
                assertEquals(Set.of(fromDoc), collectBitSet(matches, upTo - offset, offset));

                assertEquals(
                    numDocs,
                    new IndexSearcher(reader).count(SortedNumericDocValuesField.newSlowRangeQuery(field, Long.MIN_VALUE, Long.MAX_VALUE))
                );
            }
        }
    }

    public void testConjunctionOfRangeFiltersMatchesBruteForce() throws IOException {
        final String field1 = "dense_value";
        final String field2 = "dense_value2";
        int numDocs = randomIntBetween(1024, 4096 * 4);
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, getTimeSeriesIndexWriterConfig(null, TIMESTAMP_FIELD))) {
            long ts = BASE_TIMESTAMP;
            for (int i = 0; i < numDocs; i++) {
                var d = new Document();
                d.add(SortedNumericDocValuesField.indexedField(TIMESTAMP_FIELD, ts));
                d.add(SortedNumericDocValuesField.indexedField(field1, randomLongBetween(0, 16)));
                d.add(SortedNumericDocValuesField.indexedField(field2, randomLongBetween(0, 16)));
                ts += 1000L;
                iw.addDocument(d);
            }
            iw.forceMerge(1);
            try (var reader = DirectoryReader.open(iw)) {
                var leafReader = reader.leaves().getFirst().reader();
                assertNotNull(leafReader.getDocValuesSkipper(field1));
                assertNotNull(leafReader.getDocValuesSkipper(field2));
                int maxDoc = leafReader.maxDoc();
                long[] v1 = readSingleValued(leafReader, field1, maxDoc);
                long[] v2 = readSingleValued(leafReader, field2, maxDoc);
                var searcher = new IndexSearcher(reader);
                for (int iter = 0; iter < 20; iter++) {
                    long lo1 = randomLongBetween(0, 16), hi1 = randomLongBetween(lo1, 16);
                    long lo2 = randomLongBetween(0, 16), hi2 = randomLongBetween(lo2, 16);
                    var query = new BooleanQuery.Builder().add(
                        SortedNumericDocValuesField.newSlowRangeQuery(field1, lo1, hi1),
                        BooleanClause.Occur.FILTER
                    ).add(SortedNumericDocValuesField.newSlowRangeQuery(field2, lo2, hi2), BooleanClause.Occur.FILTER).build();

                    int expected = 0;
                    for (int doc = 0; doc < maxDoc; doc++) {
                        if (lo1 <= v1[doc] && v1[doc] <= hi1 && lo2 <= v2[doc] && v2[doc] <= hi2) {
                            expected++;
                        }
                    }
                    assertEquals("[" + lo1 + "," + hi1 + "] AND [" + lo2 + "," + hi2 + "]", expected, searcher.count(query));
                }
            }
        }
    }

    private static long[] readSingleValued(LeafReader reader, String field, int maxDoc) throws IOException {
        long[] values = new long[maxDoc];
        var singleton = DocValues.unwrapSingleton(DocValues.getSortedNumeric(reader, field));
        for (int doc = 0; doc < maxDoc; doc++) {
            values[doc] = singleton.advanceExact(doc) ? singleton.longValue() : Long.MIN_VALUE;
        }
        return values;
    }

    private static void assertRangeBits(long[] values, FixedBitSet matches, int fromDoc, int toDoc, long lower, long upper) {
        for (int doc = fromDoc; doc < toDoc; doc++) {
            assertEquals("doc=" + doc, values[doc] >= lower && values[doc] <= upper, matches.get(doc));
        }
    }

    private void assertLuceneRangeIterator(LeafReader leafReader, String field, Set<Integer> expected, int offset) throws IOException {
        var values = getBaseDenseNumericValues(leafReader, field);
        var skipper = leafReader.getDocValuesSkipper(field);
        var iterator = DocValuesRangeIterator.forRange(values, skipper, 1L, 1L);
        var approximation = iterator.approximation();
        var matches = new FixedBitSet(leafReader.maxDoc() - offset);

        for (int doc = approximation.advance(offset); doc != DocIdSetIterator.NO_MORE_DOCS; doc = approximation.docID()) {
            assertEquals("doc=" + doc, expected.contains(doc), iterator.matches());
            int runEnd = iterator.docIDRunEnd();
            assertTrue("doc=" + doc + ", runEnd=" + runEnd, runEnd >= doc);
            if (runEnd > doc) {
                for (int runDoc = doc; runDoc < Math.min(runEnd, leafReader.maxDoc()); runDoc++) {
                    assertTrue("doc=" + doc + ", runDoc=" + runDoc + ", runEnd=" + runEnd, expected.contains(runDoc));
                }
            }

            int upTo = Math.min(leafReader.maxDoc(), doc + 257);
            iterator.intoBitSet(upTo, matches, offset);
            assertTrue(approximation.docID() >= upTo);
        }

        Set<Integer> expectedFromOffset = new HashSet<>(expected);
        expectedFromOffset.removeIf(doc -> doc < offset);
        assertEquals(expectedFromOffset, collectBitSet(matches, matches.length(), offset));
    }

    private Set<Integer> matchingDocs(LeafReader leafReader, String field, long lower, long upper) throws IOException {
        Set<Integer> expected = new HashSet<>();
        var brute = getBaseDenseNumericValues(leafReader, field);
        assertNotNull(brute);
        for (int doc = brute.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = brute.nextDoc()) {
            long v = brute.longValue();
            if (v >= lower && v <= upper) {
                expected.add(doc);
            }
        }
        return expected;
    }

    private void assertRangeIntoBitSet(LeafReader leafReader, String field, int numDocs, long lower, long upper) throws IOException {
        Set<Integer> expected = matchingDocs(leafReader, field, lower, upper);

        // Pass 1: single full window, offset=0
        {
            var bitSet = new FixedBitSet(numDocs);
            getBaseDenseNumericValues(leafReader, field).rangeIntoBitSet(0, numDocs, lower, upper, bitSet, 0);
            assertEquals("rangeIntoBitSet single window [" + lower + "," + upper + "]", expected, collectBitSet(bitSet, numDocs, 0));
        }

        // Pass 2: repeated partial windows
        {
            var ndv = getBaseDenseNumericValues(leafReader, field);
            var bitSet = new FixedBitSet(numDocs);
            for (int pos = 0; pos < numDocs;) {
                int upTo = pos + randomIntBetween(1, numDocs - pos);
                ndv.rangeIntoBitSet(pos, upTo, lower, upper, bitSet, 0);
                pos = upTo;
            }
            assertEquals("rangeIntoBitSet partial windows [" + lower + "," + upper + "]", expected, collectBitSet(bitSet, numDocs, 0));
        }

        // Pass 3: non-zero offset — bitSet covers [offset, numDocs)
        if (numDocs > 1) {
            int offset = numDocs / 2;
            Set<Integer> expectedFromOffset = new HashSet<>(expected);
            expectedFromOffset.removeIf(doc -> doc < offset);
            var bitSet = new FixedBitSet(numDocs - offset);
            getBaseDenseNumericValues(leafReader, field).rangeIntoBitSet(offset, numDocs, lower, upper, bitSet, offset);
            assertEquals(
                "rangeIntoBitSet non-zero offset [" + lower + "," + upper + "]",
                expectedFromOffset,
                collectBitSet(bitSet, numDocs - offset, offset)
            );
        }
    }

    private static Set<Integer> collectBitSet(FixedBitSet bitSet, int limit, int offset) throws IOException {
        Set<Integer> docs = new HashSet<>();
        bitSet.forEach(0, limit, offset, docs::add);
        return docs;
    }

    private void assertRangeQuerySearcher(LeafReader leafReader, String field, IndexSearcher searcher, int numDocs, long lower, long upper)
        throws IOException {
        Set<Integer> expected = matchingDocs(leafReader, field, lower, upper);

        var query = SortedNumericDocValuesField.newSlowRangeQuery(field, lower, upper);
        var topDocs = searcher.search(query, numDocs + 1);
        assertEquals("hit count for range [" + lower + "," + upper + "]", expected.size(), (int) topDocs.totalHits.value());
        Set<Integer> actual = new HashSet<>();
        for (var scoreDoc : topDocs.scoreDocs) {
            actual.add(scoreDoc.doc);
        }
        assertEquals("hit set for range [" + lower + "," + upper + "]", expected, actual);
    }

    public void testRandomSparseNumericIntoBitSet() throws IOException {
        doTestRandomIntoBitSet(
            doc -> doc.add(new NumericDocValuesField("num", random().nextLong())),
            reader -> reader.getNumericDocValues("num"),
            () -> random().nextBoolean() ? random().nextBoolean() : random().nextInt(50) == 0
        );
    }

    public void testRandomDenseSortedNumericIntoBitSet() throws IOException {
        doTestRandomIntoBitSet(doc -> {
            doc.add(new SortedNumericDocValuesField("num", random().nextLong()));
            doc.add(new SortedNumericDocValuesField("num", random().nextLong()));
        }, reader -> reader.getSortedNumericDocValues("num"), () -> true);
    }

    public void testRandomSparseSortedNumericIntoBitSet() throws IOException {
        int n = random().nextInt(50) + 1;
        doTestRandomIntoBitSet(doc -> {
            doc.add(new SortedNumericDocValuesField("num", random().nextLong()));
            doc.add(new SortedNumericDocValuesField("num", random().nextLong()));
        }, reader -> reader.getSortedNumericDocValues("num"), () -> random().nextInt(n) == 0);
    }

    public void testRandomDenseSortedIntoBitSet() throws IOException {
        doTestRandomIntoBitSet(
            doc -> doc.add(new SortedDocValuesField("num", new BytesRef("" + random().nextLong()))),
            reader -> reader.getSortedDocValues("num"),
            () -> true
        );
    }

    public void testRandomSparseSortedIntoBitSet() throws IOException {
        int n = random().nextInt(50) + 1;
        doTestRandomIntoBitSet(
            doc -> doc.add(new SortedDocValuesField("num", new BytesRef("" + random().nextLong()))),
            reader -> reader.getSortedDocValues("num"),
            () -> random().nextInt(n) == 0
        );
    }

    public void testRandomDenseSortedSetIntoBitSet() throws IOException {
        doTestRandomIntoBitSet(doc -> {
            doc.add(new SortedSetDocValuesField("num", new BytesRef("" + random().nextLong())));
            doc.add(new SortedSetDocValuesField("num", new BytesRef("" + random().nextLong())));
        }, reader -> reader.getSortedSetDocValues("num"), () -> true);
    }

    public void testRandomSparseSortedSetIntoBitSet() throws IOException {
        int n = random().nextInt(50) + 1;
        doTestRandomIntoBitSet(doc -> {
            doc.add(new SortedSetDocValuesField("num", new BytesRef("" + random().nextLong())));
            doc.add(new SortedSetDocValuesField("num", new BytesRef("" + random().nextLong())));
        }, reader -> reader.getSortedSetDocValues("num"), () -> random().nextInt(n) == 0);
    }

    public void testRandomDenseBinaryIntoBitSet() throws IOException {
        doTestRandomIntoBitSet(doc -> {
            byte[] bytes = new byte[10];
            random().nextBytes(bytes);
            doc.add(new BinaryDocValuesField("num", new BytesRef(bytes)));
        }, reader -> reader.getBinaryDocValues("num"), () -> true);
    }

    public void testRandomSparseBinaryIntoBitSet() throws IOException {
        int n = random().nextInt(50) + 1;
        doTestRandomIntoBitSet(doc -> {
            byte[] bytes = new byte[10];
            random().nextBytes(bytes);
            doc.add(new BinaryDocValuesField("num", new BytesRef(bytes)));
        }, reader -> reader.getBinaryDocValues("num"), () -> random().nextInt(n) == 0);
    }

    public void doTestRandomIntoBitSet(
        Consumer<Document> consumer,
        IOFunction<LeafReader, DocIdSetIterator> producer,
        Supplier<Boolean> addDocument
    ) throws IOException {
        int numDocs = atLeast(100);
        int docsWithField = 0;
        try (Directory dir = newDirectory()) {
            try (IndexWriter w = new IndexWriter(dir, newIndexWriterConfig())) {

                for (int i = 0; i < numDocs; i++) {
                    Document doc = new Document();
                    if (addDocument.get()) {
                        docsWithField++;
                        consumer.accept(doc);
                    }
                    w.addDocument(doc);
                }
                w.commit();
                w.forceMerge(1);

                try (DirectoryReader reader = DirectoryReader.open(w)) {
                    LeafReader leaf = getOnlyLeafReader(reader);
                    for (int i = 0; i < 20; i++) {
                        int start = random().nextInt(numDocs - 1);
                        int upTo = random().nextInt(start, numDocs);

                        int offset = start == 0 ? 0 : random().nextInt(start);
                        FixedBitSet bitSet = new FixedBitSet(numDocs - offset);
                        FixedBitSet expectedBitSet = new FixedBitSet(numDocs - offset);

                        DocIdSetIterator values = producer.apply(leaf);
                        DocIdSetIterator expected = producer.apply(leaf);
                        if (docsWithField == 0) {
                            assertNull(values);
                            return; // no more to be tested
                        }
                        assertNotNull(values);
                        values.advance(start);
                        expected.advance(start);
                        assertEquals(expected.docID(), values.docID());
                        if (values.docID() == DocIdSetIterator.NO_MORE_DOCS) {
                            continue;
                        }
                        values.intoBitSet(upTo, bitSet, offset);
                        for (int doc = expected.docID(); doc < upTo; doc = expected.nextDoc()) {
                            expectedBitSet.set(doc - offset);
                        }
                        assertEquals(expected.docID(), values.docID());
                        assertEquals(expectedBitSet, bitSet);
                    }
                }
            }
        }
    }

    /**
     * Tests that the raw-block probe ({@link TSDBBinaryDocValues#rawSingleValueBlock}) correctly
     * identifies single-doc blocks for oversized values, returns {@code null} for small values in
     * multi-doc blocks, and does not disturb the decode state when interleaved with
     * {@link org.apache.lucene.index.BinaryDocValues#binaryValue()} calls.
     *
     * <p>The interleave assertion is the key regression test for the probe/decode cursor isolation:
     * if anyone routes the probe through {@code findAndUpdateBlock} (which mutates
     * {@code startDocNumForBlock}/{@code limitDocNumForBlock} without advancing {@code lastBlockId}),
     * a subsequent {@code binaryValue()} would return bytes from the wrong block.
     */
    public void testRawSingleDocBlockHandoff() throws IOException {
        final int threshold = 512 * 1024;
        final String binaryField = "binary_field";
        final boolean sparse = randomBoolean();

        // Build a value list: small | oversized | small | oversized | small (tail)
        // The two oversized values should each land in a single-doc block (after the write-side
        // pre-flush added by this change). Small values share a block.
        List<String> values = new ArrayList<>();
        int smallCount = randomIntBetween(3, 10);
        for (int i = 0; i < smallCount; i++) {
            values.add(sparse && randomBoolean() ? null : randomAlphaOfLengthBetween(1, 20));
        }
        // First oversized value: just above the threshold so it is a single-doc block.
        values.add(randomAlphaOfLength(threshold + 1024));
        for (int i = 0; i < randomIntBetween(2, 5); i++) {
            values.add(sparse && randomBoolean() ? null : randomAlphaOfLengthBetween(1, 20));
        }
        // Second oversized value.
        values.add(randomAlphaOfLength(threshold + 2048));
        for (int i = 0; i < randomIntBetween(1, 4); i++) {
            values.add(randomAlphaOfLengthBetween(1, 20));
        }

        // Map timestamp → expected value so we can verify exact bytes after the index sort
        // has reordered docs within the segment (all docs share one hostname, so the secondary
        // sort by timestamp DESC is what determines physical order).
        Map<Long, String> expectedByTimestamp = new HashMap<>();
        for (int i = 0; i < values.size(); i++) {
            if (values.get(i) != null) {
                expectedByTimestamp.put(BASE_TIMESTAMP + i * 1000L, values.get(i));
            }
        }

        var config = getTimeSeriesIndexWriterConfig(HOSTNAME_FIELD, TIMESTAMP_FIELD);
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {
            // Write everything in a single segment so we test the read-side probe on a flushed seg.
            for (int i = 0; i < values.size(); i++) {
                var d = new Document();
                d.add(new SortedDocValuesField(HOSTNAME_FIELD, new BytesRef("host-1")));
                d.add(new SortedNumericDocValuesField(TIMESTAMP_FIELD, BASE_TIMESTAMP + i * 1000L));
                if (values.get(i) != null) {
                    d.add(new BinaryDocValuesField(binaryField, new BytesRef(values.get(i))));
                }
                iw.addDocument(d);
            }
            iw.commit();

            try (var reader = DirectoryReader.open(iw)) {
                var leaf = reader.leaves().getFirst().reader();
                var tsdb = getTSDBBinaryValues(leaf, binaryField);
                assertNotNull(tsdb);
                // Read timestamp alongside binary DV to map back to expected values after sort.
                var timestampDV = DocValues.unwrapSingleton(leaf.getSortedNumericDocValues(TIMESTAMP_FIELD));
                assertNotNull(timestampDV);

                // Iterate in doc order, probing each doc and asserting exact bytes.
                Set<Integer> oversizedDocIds = new HashSet<>();
                for (int doc = tsdb.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = tsdb.nextDoc()) {
                    assertTrue(timestampDV.advanceExact(doc));
                    long ts = timestampDV.longValue();
                    String expectedStr = expectedByTimestamp.get(ts);
                    assertNotNull("every doc with a binary value must have a timestamp mapping", expectedStr);

                    // First probe — before calling binaryValue(). Pass the format threshold so
                    // that small values do not return a raw block and trigger the size assertion.
                    RawBinaryBlock raw = tsdb.rawSingleValueBlock(threshold);

                    if (raw != null) {
                        // This is an oversized value in its own block.
                        assertThat("raw block must have positive uncompressed length", raw.uncompressedLength(), greaterThan(0));
                        assertThat("raw block must meet minimum size", raw.uncompressedLength(), greaterThan(threshold - 1));
                        oversizedDocIds.add(doc);
                    }

                    // Call binaryValue() — must work regardless of whether we probed.
                    BytesRef actualValue = tsdb.binaryValue();
                    assertNotNull(actualValue);
                    assertEquals("bytes must round-trip through write and read", new BytesRef(expectedStr), actualValue);
                    // If we got a raw block, verify the decoded length matches.
                    if (raw != null) {
                        assertEquals(
                            "rawSingleValueBlock uncompressedLength must match binaryValue().length",
                            actualValue.length,
                            raw.uncompressedLength()
                        );
                    }

                    // Probe again after binaryValue() — must still work and return the same answer.
                    // This is the regression test for §1's decoder-state isolation: if rawSingleValueBlock
                    // corrupted the decode cursor, the second probe would return stale state.
                    RawBinaryBlock rawAgain = tsdb.rawSingleValueBlock(threshold);
                    if (raw != null) {
                        assertNotNull("second probe must also return non-null for the same oversized doc", rawAgain);
                        assertEquals(raw.uncompressedLength(), rawAgain.uncompressedLength());
                    } else {
                        assertNull("second probe must also return null for a small/multi-doc value", rawAgain);
                    }
                }

                // The two oversized values are threshold+1024 and threshold+2048 bytes, always above
                // the gate; at least one must have been detected.
                assertFalse("at least one oversized value should have been detected", oversizedDocIds.isEmpty());
            }
        }
    }

    /**
     * Verifies that a force merge of multiple index-sorted segments containing oversized binary
     * values produces correct results (exact byte equality), and that the verbatim-copy fast path
     * actually fired.
     *
     * <p>The InfoStream assertion is the key observability check: zstd is deterministic at a fixed
     * level, so a verbatim-copied and a re-compressed segment are byte-identical — we cannot observe
     * the optimization from output bytes alone. The byte-equality check after merge is therefore not
     * redundant with the InfoStream assertion: it catches wrong-doc copies (the failure mode of a
     * probe that corrupted its cursor) that would also produce the InfoStream message.
     */
    public void testForceMergeWithOversizedBinaryValues() throws IOException {
        final int threshold = 512 * 1024;
        final String denseField = "binary_dense";
        final String sparseField = "binary_sparse";
        // Oversized values are just above the threshold to keep CI heap sane.
        final int oversizedLen = threshold + 1024;
        final int numSmall = randomIntBetween(5, 20);
        final int numSegments = randomIntBetween(2, 4);

        // Pre-generate all document values so we can verify exact bytes after the force merge
        // has reordered docs across segments under the index sort.
        // Segment seg uses timestamps BASE + seg, BASE + seg + numSegments, ...,
        // BASE + seg + numSmall * numSegments. All segments share the same hostname so their
        // timestamps interleave, which forces needsIndexSort=true during the merge.
        final Map<Long, String> expectedDense = new HashMap<>();
        final Map<Long, String> expectedSparse = new HashMap<>();
        for (int seg = 0; seg < numSegments; seg++) {
            for (int i = 0; i < numSmall; i++) {
                long ts = BASE_TIMESTAMP + seg + (long) i * numSegments;
                expectedDense.put(ts, randomAlphaOfLengthBetween(1, 20));
                if (randomBoolean()) {
                    expectedSparse.put(ts, randomAlphaOfLengthBetween(1, 20));
                }
            }
            // The oversized value — must land in its own single-doc block after the write-side
            // pre-flush. Highest timestamp per segment so it sorts to physical doc 0 (timestamp DESC).
            long oversizedTs = BASE_TIMESTAMP + seg + (long) numSmall * numSegments;
            expectedDense.put(oversizedTs, randomAlphaOfLength(oversizedLen));
            expectedSparse.put(oversizedTs, randomAlphaOfLength(oversizedLen));
        }

        // Use a codec with optimized merge always enabled so the InfoStream assertion fires
        // unconditionally, regardless of how the subclass's main codec randomizes that flag.
        var baos = new ByteArrayOutputStream();
        var config = getTimeSeriesIndexWriterConfig(HOSTNAME_FIELD, TIMESTAMP_FIELD, getCodecWithOptimizedMerge());
        config.setInfoStream(new PrintStreamInfoStream(new PrintStream(baos, true, StandardCharsets.UTF_8)));
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {
            for (int seg = 0; seg < numSegments; seg++) {
                for (int i = 0; i < numSmall; i++) {
                    long ts = BASE_TIMESTAMP + seg + (long) i * numSegments;
                    var d = new Document();
                    d.add(new SortedDocValuesField(HOSTNAME_FIELD, new BytesRef("host-1")));
                    d.add(new SortedNumericDocValuesField(TIMESTAMP_FIELD, ts));
                    d.add(new BinaryDocValuesField(denseField, new BytesRef(expectedDense.get(ts))));
                    if (expectedSparse.containsKey(ts)) {
                        d.add(new BinaryDocValuesField(sparseField, new BytesRef(expectedSparse.get(ts))));
                    }
                    iw.addDocument(d);
                }
                long oversizedTs = BASE_TIMESTAMP + seg + (long) numSmall * numSegments;
                var d = new Document();
                d.add(new SortedDocValuesField(HOSTNAME_FIELD, new BytesRef("host-1")));
                d.add(new SortedNumericDocValuesField(TIMESTAMP_FIELD, oversizedTs));
                d.add(new BinaryDocValuesField(denseField, new BytesRef(expectedDense.get(oversizedTs))));
                d.add(new BinaryDocValuesField(sparseField, new BytesRef(expectedSparse.get(oversizedTs))));
                iw.addDocument(d);
                iw.commit();
            }

            iw.forceMerge(1);

            // Check values round-trip with exact byte equality.
            try (var reader = DirectoryReader.open(iw)) {
                assertEquals(1, reader.leaves().size());
                var leaf = reader.leaves().getFirst().reader();

                // Dense field: every doc has a value; verify exact bytes via timestamp lookup.
                {
                    var denseDV = leaf.getBinaryDocValues(denseField);
                    assertNotNull(denseDV);
                    var tsDV = DocValues.unwrapSingleton(leaf.getSortedNumericDocValues(TIMESTAMP_FIELD));
                    while (denseDV.nextDoc() != DocIdSetIterator.NO_MORE_DOCS) {
                        int doc = denseDV.docID();
                        assertTrue(tsDV.advanceExact(doc));
                        long ts = tsDV.longValue();
                        assertEquals(
                            "dense value must round-trip for doc " + doc,
                            new BytesRef(expectedDense.get(ts)),
                            denseDV.binaryValue()
                        );
                    }
                }

                // Dense field again: verify the length-reader path (exercises decodeLength).
                {
                    var denseDV = getTSDBBinaryValues(leaf, denseField);
                    assertNotNull(denseDV);
                    var tsDV = DocValues.unwrapSingleton(leaf.getSortedNumericDocValues(TIMESTAMP_FIELD));
                    var lengthReader = denseDV.toLengthValues();
                    while (denseDV.nextDoc() != DocIdSetIterator.NO_MORE_DOCS) {
                        int doc = denseDV.docID();
                        assertTrue(tsDV.advanceExact(doc));
                        long ts = tsDV.longValue();
                        int expectedLen = expectedDense.get(ts).length();
                        assertTrue(lengthReader.advanceExact(doc));
                        assertEquals("length must match via toLengthValues for doc " + doc, expectedLen, lengthReader.longValue());
                    }
                }

                // Sparse field: verify exact bytes via timestamp lookup.
                {
                    var sparseDV = leaf.getBinaryDocValues(sparseField);
                    assertNotNull(sparseDV);
                    var tsDV = DocValues.unwrapSingleton(leaf.getSortedNumericDocValues(TIMESTAMP_FIELD));
                    int sparseCount = 0;
                    while (sparseDV.nextDoc() != DocIdSetIterator.NO_MORE_DOCS) {
                        int doc = sparseDV.docID();
                        assertTrue(tsDV.advanceExact(doc));
                        long ts = tsDV.longValue();
                        assertNotNull("sparse doc " + doc + " must have an expected value", expectedSparse.get(ts));
                        assertEquals(
                            "sparse value must round-trip for doc " + doc,
                            new BytesRef(expectedSparse.get(ts)),
                            sparseDV.binaryValue()
                        );
                        sparseCount++;
                    }
                    assertTrue("sparse field should have values", sparseCount > 0);
                }
            }
        }

        // The InfoStream assertion: the verbatim-copy message must have fired at least once (one
        // oversized single-doc block per source segment per field).
        assertTrue("verbatim-copy must have fired during merge", baos.toString(StandardCharsets.UTF_8).contains("copied binary block of"));
    }

    /**
     * Verifies the merge path when <em>every</em> value in a field is oversized — the case that
     * catches a missed update to the three writer bookkeeping fields ({@code totalChunks},
     * {@code maxUncompressedBlockLength}, {@code maxNumDocsInAnyBlock}) in
     * {@code addRawBlock}. If any of those were omitted, every block would arrive via the verbatim
     * path and none via {@code flushData}, so the field's metadata would be wrong and reads would
     * fail or silently return corrupt bytes.
     */
    public void testMergeAllOversizedBinaryValues() throws IOException {
        final int threshold = 512 * 1024;
        final String binaryField = "binary_all_oversized";
        final int oversizedLen = threshold + 1024;
        final int numSegments = randomIntBetween(2, 4);
        final int docsPerSegment = randomIntBetween(2, 5);

        // Pre-generate all values so we can verify exact bytes after merge.
        // Segment seg uses timestamps BASE + seg, BASE + seg + numSegments, ...,
        // BASE + seg + (docsPerSegment-1) * numSegments. All segments share the same hostname so
        // their timestamps interleave in sort order, forcing needsIndexSort=true during the merge.
        final Map<Long, String> expectedByTimestamp = new HashMap<>();
        for (int seg = 0; seg < numSegments; seg++) {
            for (int doc = 0; doc < docsPerSegment; doc++) {
                long ts = BASE_TIMESTAMP + seg + (long) doc * numSegments;
                expectedByTimestamp.put(ts, randomAlphaOfLength(oversizedLen));
            }
        }

        // Use a codec with optimized merge always enabled so the InfoStream assertion fires.
        var baos = new ByteArrayOutputStream();
        var config = getTimeSeriesIndexWriterConfig(HOSTNAME_FIELD, TIMESTAMP_FIELD, getCodecWithOptimizedMerge());
        config.setInfoStream(new PrintStreamInfoStream(new PrintStream(baos, true, StandardCharsets.UTF_8)));
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {
            for (int seg = 0; seg < numSegments; seg++) {
                for (int doc = 0; doc < docsPerSegment; doc++) {
                    long ts = BASE_TIMESTAMP + seg + (long) doc * numSegments;
                    var d = new Document();
                    // All segments share host-1 so that their timestamps interleave in the index sort
                    // (hostname ASC, timestamp DESC), which forces needsIndexSort=true at merge time.
                    d.add(new SortedDocValuesField(HOSTNAME_FIELD, new BytesRef("host-1")));
                    d.add(new SortedNumericDocValuesField(TIMESTAMP_FIELD, ts));
                    d.add(new BinaryDocValuesField(binaryField, new BytesRef(expectedByTimestamp.get(ts))));
                    iw.addDocument(d);
                }
                iw.commit();
            }

            iw.forceMerge(1);

            try (var reader = DirectoryReader.open(iw)) {
                assertEquals(1, reader.leaves().size());
                var leaf = reader.leaves().getFirst().reader();
                var tsDV = DocValues.unwrapSingleton(leaf.getSortedNumericDocValues(TIMESTAMP_FIELD));
                var binaryDV = leaf.getBinaryDocValues(binaryField);
                assertNotNull(binaryDV);
                int count = 0;
                while (binaryDV.nextDoc() != DocIdSetIterator.NO_MORE_DOCS) {
                    int doc = binaryDV.docID();
                    assertTrue(tsDV.advanceExact(doc));
                    long ts = tsDV.longValue();
                    assertEquals(
                        "all-oversized field: value must round-trip for doc " + doc,
                        new BytesRef(expectedByTimestamp.get(ts)),
                        binaryDV.binaryValue()
                    );
                    count++;
                }
                assertEquals("all docs must have a value", numSegments * docsPerSegment, count);
            }
        }

        // Every value is oversized, so every source block is a single-doc block and every merge
        // step goes through addRawBlock. The InfoStream must have fired at least once.
        assertTrue(
            "verbatim-copy must have fired for all-oversized field",
            baos.toString(StandardCharsets.UTF_8).contains("copied binary block of")
        );
    }

    /**
     * Verifies that after the write-side pre-flush (flush pending block before an oversized value),
     * an oversized value written to a fresh segment lands in a single-doc block — observable by
     * {@link TSDBBinaryDocValues#rawSingleValueBlock} returning non-null for it.
     */
    public void testOversizedValueAlwaysLandsInSingleDocBlock() throws IOException {
        final int threshold = 512 * 1024;
        final String binaryField = "binary_field";
        final int oversizedLen = threshold + 512;

        var config = getTimeSeriesIndexWriterConfig(HOSTNAME_FIELD, TIMESTAMP_FIELD);
        try (var dir = newDirectory(); var iw = new IndexWriter(dir, config)) {
            // Mix small values with an oversized value in the middle. The oversized value must land
            // alone regardless of what preceded it.
            int smallBefore = randomIntBetween(2, 10);
            for (int i = 0; i < smallBefore; i++) {
                var d = new Document();
                d.add(new SortedDocValuesField(HOSTNAME_FIELD, new BytesRef("host-1")));
                d.add(new SortedNumericDocValuesField(TIMESTAMP_FIELD, BASE_TIMESTAMP + i));
                d.add(new BinaryDocValuesField(binaryField, new BytesRef(randomAlphaOfLengthBetween(1, 20))));
                iw.addDocument(d);
            }
            final String oversizedValue = randomAlphaOfLength(oversizedLen);
            int oversizedDocIndex = smallBefore;
            var od = new Document();
            od.add(new SortedDocValuesField(HOSTNAME_FIELD, new BytesRef("host-1")));
            od.add(new SortedNumericDocValuesField(TIMESTAMP_FIELD, BASE_TIMESTAMP + oversizedDocIndex));
            od.add(new BinaryDocValuesField(binaryField, new BytesRef(oversizedValue)));
            iw.addDocument(od);
            int smallAfter = randomIntBetween(1, 5);
            for (int i = 0; i < smallAfter; i++) {
                var d = new Document();
                d.add(new SortedDocValuesField(HOSTNAME_FIELD, new BytesRef("host-1")));
                d.add(new SortedNumericDocValuesField(TIMESTAMP_FIELD, BASE_TIMESTAMP + oversizedDocIndex + 1 + i));
                d.add(new BinaryDocValuesField(binaryField, new BytesRef(randomAlphaOfLengthBetween(1, 20))));
                iw.addDocument(d);
            }
            iw.commit();

            try (var reader = DirectoryReader.open(iw)) {
                var leaf = reader.leaves().getFirst().reader();
                var tsdb = getTSDBBinaryValues(leaf, binaryField);
                assertNotNull(tsdb);

                boolean foundOversized = false;
                for (int doc = tsdb.nextDoc(); doc != DocIdSetIterator.NO_MORE_DOCS; doc = tsdb.nextDoc()) {
                    BytesRef val = tsdb.binaryValue();
                    if (val.length == oversizedLen) {
                        // This is the oversized value. It must be the sole doc in its block.
                        RawBinaryBlock raw = tsdb.rawSingleValueBlock(threshold);
                        assertNotNull(
                            "Oversized value (length="
                                + oversizedLen
                                + ") must land in a single-doc block "
                                + "and rawSingleValueBlock must return non-null",
                            raw
                        );
                        assertEquals(oversizedLen, raw.uncompressedLength());
                        foundOversized = true;
                    }
                }
                assertTrue("Should have found the oversized value", foundOversized);
            }
        }
    }
}
