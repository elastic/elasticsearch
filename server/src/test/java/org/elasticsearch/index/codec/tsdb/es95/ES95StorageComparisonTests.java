/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.tsdb.es95;

import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.LogByteSizeMergePolicy;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.NumericUtils;
import org.elasticsearch.core.Strings;
import org.elasticsearch.index.codec.tsdb.BinaryDVCompressionMode;
import org.elasticsearch.index.codec.tsdb.pipeline.FieldContext;
import org.elasticsearch.index.codec.tsdb.pipeline.FieldContextResolver;
import org.elasticsearch.index.codec.tsdb.pipeline.MetricRole;
import org.elasticsearch.index.codec.tsdb.pipeline.PipelineConfig;
import org.elasticsearch.index.codec.tsdb.pipeline.PipelineDescriptor;
import org.elasticsearch.index.codec.tsdb.pipeline.PipelineDescriptor.DataType;
import org.elasticsearch.index.codec.tsdb.pipeline.StageSpec;
import org.elasticsearch.index.codec.tsdb.pipeline.numeric.NumericCodecFactory;
import org.elasticsearch.index.codec.tsdb.pipeline.numeric.NumericDecoder;
import org.elasticsearch.index.codec.tsdb.pipeline.numeric.NumericEncoder;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.Random;

/**
 * End-to-end storage comparison for ES95 numeric doc values. Generates a TSDB-shaped dataset from a fixed seed,
 * writes each field on its own into a single segment through the production ES95 format, and reports the bytes the
 * field takes in the doc values data and metadata files. Every field is read back and checked.
 *
 * <p>The data and the seed are fixed, so the same test on different branches produces directly comparable numbers.
 * Results are logged as {@code STORAGE|scenario|blockSize|field|bytes|bytesPerValue}; run with
 * {@code -Dtests.output=always} and grep for {@code STORAGE|}.
 */
public class ES95StorageComparisonTests extends ESTestCase {

    private static final long SEED = 42L;
    private static final long END_TIMESTAMP = 1_700_000_000_000L;
    private static final long INTERVAL_MS = 10_000L;

    /** A field: its name, how the mapper would describe it, and how its values are generated. */
    private enum Field {
        TIMESTAMP("@timestamp", DataType.LONG, null),
        LONG_COUNTER("long_counter", DataType.LONG, MetricRole.COUNTER),
        LONG_GAUGE("long_gauge", DataType.LONG, MetricRole.GAUGE),
        LONG_GAUGE_MIXED_SIGN("long_gauge_mixed_sign", DataType.LONG, MetricRole.GAUGE),
        DOUBLE_GAUGE("double_gauge", DataType.DOUBLE, MetricRole.GAUGE),
        DOUBLE_GAUGE_MIXED_SIGN("double_gauge_mixed_sign", DataType.DOUBLE, MetricRole.GAUGE),
        DOUBLE_COUNTER("double_counter", DataType.DOUBLE, MetricRole.COUNTER);

        final String fieldName;
        final DataType dataType;
        final MetricRole role;

        Field(String fieldName, DataType dataType, MetricRole role) {
            this.fieldName = fieldName;
            this.dataType = dataType;
            this.role = role;
        }
    }

    /** Mirrors what {@code PerFieldFormatSupplier} would resolve for the mapped fields above. */
    private static final FieldContextResolver RESOLVER = (fieldName, blockSize) -> {
        for (Field field : Field.values()) {
            if (field.fieldName.equals(fieldName)) {
                return new FieldContext(blockSize, fieldName, field.dataType, field.role);
            }
        }
        return new FieldContext(blockSize, fieldName, null, null);
    };

    /** A large segment: 200 series of one hour at 10 s, so the last block is a small share of each field. */
    public void testLargeSegment() throws IOException {
        runScenario("large", 200, 360);
    }

    /** A small segment, as written by a refresh: 20 series of 50 samples, where the last block matters more. */
    public void testSmallSegment() throws IOException {
        runScenario("small", 20, 50);
    }

    /**
     * Sweeps the numeric block size on the large segment. Production only offers 128 and 512; larger blocks give a
     * per-block compressor such as Zstandard more input, at the cost of decoding more values per random read.
     * Results are logged as {@code STORAGE_SWEEP|blockSize|field|bytes|bytesPerValue}.
     */
    public void testBlockSizeSweep() throws IOException {
        final int seriesCount = 200;
        final int samplesPerSeries = 360;
        final int numDocs = seriesCount * samplesPerSeries;
        for (int shift = 7; shift <= 12; shift++) {
            final int blockSize = 1 << shift;
            final DocValuesFormat format = new ES95TSDBDocValuesFormat(
                ES95TSDBDocValuesFormat.DEFAULT_SKIP_INDEX_INTERVAL_SIZE,
                ES95TSDBDocValuesFormat.ORDINAL_RANGE_ENCODING_MIN_DOC_PER_ORDINAL,
                true,
                BinaryDVCompressionMode.COMPRESSED_ZSTD_LEVEL_1,
                true,
                shift,
                false,
                ES95TSDBDocValuesFormat.BINARY_DV_BLOCK_BYTES_THRESHOLD_DEFAULT,
                ES95TSDBDocValuesFormat.BINARY_DV_BLOCK_COUNT_THRESHOLD_DEFAULT,
                NumericCodecFactory.DEFAULT,
                ES95NumericFieldReader::defaultFallbackDecoder,
                RESOLVER
            );
            long total = 0;
            for (Field field : Field.values()) {
                final long bytes = writeAndMeasure(format, field.fieldName, generate(field, seriesCount, samplesPerSeries));
                total += bytes;
                logger.info(
                    "STORAGE_SWEEP|{}|{}|{}|{}",
                    blockSize,
                    field.fieldName,
                    bytes,
                    Strings.format("%.3f", (double) bytes / numDocs)
                );
            }
            logger.info("STORAGE_SWEEP|{}|TOTAL|{}|{}", blockSize, total, Strings.format("%.3f", (double) total / numDocs));
        }
    }

    /**
     * Compares terminal payloads on the large segment across block sizes. Every field keeps the transform stages the
     * production resolver picks for it; only the payload changes:
     * <ul>
     *   <li>{@code bitPack}: the production payload, no general-purpose compression.</li>
     *   <li>{@code bitPackZstd}: Zstandard over the bit-packed bytes, where values straddle byte boundaries.</li>
     *   <li>{@code byteAlignedZstd}: Zstandard over values padded to whole bytes, one value after another.</li>
     *   <li>{@code bytePlaneZstd}: Zstandard over the same bytes transposed into byte planes.</li>
     * </ul>
     * Comparing the second and third isolates the effect of byte alignment on Zstandard; the fourth shows what a
     * layout with one byte distribution per stream adds. Every value is read back through the decoder.
     * Results are logged as {@code STORAGE_PAYLOAD|blockSize|payload|field|bytes|bytesPerValue}.
     */
    public void testPayloadComparison() throws IOException {
        final int seriesCount = 200;
        final int samplesPerSeries = 360;
        final int numDocs = seriesCount * samplesPerSeries;
        final int level = StageSpec.ZstdPayload.DEFAULT_LEVEL;
        final StageSpec.PayloadSpec[] payloads = {
            new StageSpec.BitPackPayload(),
            new StageSpec.BitPackZstdPayload(level),
            new StageSpec.ZstdPayload(level),
            new StageSpec.BytePlaneZstdPayload(level) };
        for (int shift = 7; shift <= 12; shift++) {
            final int blockSize = 1 << shift;
            for (StageSpec.PayloadSpec payload : payloads) {
                final DocValuesFormat format = new ES95TSDBDocValuesFormat(
                    ES95TSDBDocValuesFormat.DEFAULT_SKIP_INDEX_INTERVAL_SIZE,
                    ES95TSDBDocValuesFormat.ORDINAL_RANGE_ENCODING_MIN_DOC_PER_ORDINAL,
                    true,
                    BinaryDVCompressionMode.COMPRESSED_ZSTD_LEVEL_1,
                    true,
                    shift,
                    false,
                    ES95TSDBDocValuesFormat.BINARY_DV_BLOCK_BYTES_THRESHOLD_DEFAULT,
                    ES95TSDBDocValuesFormat.BINARY_DV_BLOCK_COUNT_THRESHOLD_DEFAULT,
                    withPayload(payload),
                    ES95NumericFieldReader::defaultFallbackDecoder,
                    RESOLVER
                );
                final String name = payload.stageId().displayName;
                long total = 0;
                for (Field field : Field.values()) {
                    final long bytes = writeAndMeasure(format, field.fieldName, generate(field, seriesCount, samplesPerSeries));
                    total += bytes;
                    logger.info(
                        "STORAGE_PAYLOAD|{}|{}|{}|{}|{}",
                        blockSize,
                        name,
                        field.fieldName,
                        bytes,
                        Strings.format("%.3f", (double) bytes / numDocs)
                    );
                }
                logger.info("STORAGE_PAYLOAD|{}|{}|TOTAL|{}|{}", blockSize, name, total, Strings.format("%.3f", (double) total / numDocs));
            }
        }
    }

    /** Keeps the transform stages the resolver picks for each field and swaps in the given terminal payload. */
    private static NumericCodecFactory withPayload(final StageSpec.PayloadSpec payload) {
        return new NumericCodecFactory() {
            @Override
            public NumericEncoder createEncoder(PipelineConfig config) {
                return NumericCodecFactory.DEFAULT.createEncoder(
                    new PipelineConfig(config.dataType(), config.blockSize(), config.transforms(), payload)
                );
            }

            @Override
            public NumericDecoder createDecoder(PipelineDescriptor descriptor) {
                return NumericCodecFactory.DEFAULT.createDecoder(descriptor);
            }
        };
    }

    private void runScenario(final String scenario, int seriesCount, int samplesPerSeries) throws IOException {
        final int numDocs = seriesCount * samplesPerSeries;
        for (boolean large : new boolean[] { false, true }) {
            final int blockSize = large ? 512 : 128;
            final DocValuesFormat format = ES95TSDBDocValuesFormatFactory.create(large, false, false, RESOLVER);
            long total = 0;
            for (Field field : Field.values()) {
                final long[] values = generate(field, seriesCount, samplesPerSeries);
                final long bytes = writeAndMeasure(format, field.fieldName, values);
                total += bytes;
                logger.info(
                    "STORAGE|{}|{}|{}|{}|{}",
                    scenario,
                    blockSize,
                    field.fieldName,
                    bytes,
                    Strings.format("%.3f", (double) bytes / numDocs)
                );
            }
            logger.info("STORAGE|{}|{}|TOTAL|{}|{}", scenario, blockSize, total, Strings.format("%.3f", (double) total / numDocs));
        }
    }

    /**
     * Writes one field into a single segment and returns the bytes of its doc values data and metadata files.
     * Each field gets its own index so the files hold that field only.
     */
    private static long writeAndMeasure(final DocValuesFormat format, final String fieldName, final long[] values) throws IOException {
        try (Directory dir = new ByteBuffersDirectory()) {
            final LogByteSizeMergePolicy mergePolicy = new LogByteSizeMergePolicy();
            mergePolicy.setNoCFSRatio(0.0);
            final IndexWriterConfig config = new IndexWriterConfig().setCodec(TestUtil.alwaysDocValuesFormat(format))
                .setMergePolicy(mergePolicy)
                .setUseCompoundFile(false)
                .setRAMBufferSizeMB(256);
            try (IndexWriter writer = new IndexWriter(dir, config)) {
                for (long value : values) {
                    final Document doc = new Document();
                    doc.add(new NumericDocValuesField(fieldName, value));
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
            }

            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                assertEquals(1, reader.leaves().size());
                final LeafReaderContext leaf = reader.leaves().get(0);
                final NumericDocValues dv = leaf.reader().getNumericDocValues(fieldName);
                for (int i = 0; i < values.length; i++) {
                    assertEquals(i, dv.nextDoc());
                    assertEquals(fieldName + " doc " + i, values[i], dv.longValue());
                }
            }

            long bytes = 0;
            for (String file : dir.listAll()) {
                if (file.endsWith(".dvd") || file.endsWith(".dvm")) {
                    bytes += dir.fileLength(file);
                }
            }
            return bytes;
        }
    }

    /**
     * Generates one field's stored values in TSDB index order: series by series ({@code _tsid asc}), and within a
     * series newest first ({@code @timestamp desc}). Doubles are stored as sortable longs, as doc values store them.
     * Each field has its own seeded random source, so its values do not depend on which other fields exist.
     */
    private static long[] generate(final Field field, int seriesCount, int samplesPerSeries) {
        final Random rng = new Random(SEED * 31 + field.ordinal());
        final long[] out = new long[seriesCount * samplesPerSeries];
        final long[] series = new long[samplesPerSeries];
        int pos = 0;
        for (int s = 0; s < seriesCount; s++) {
            // Values in time order (oldest first); written below newest first.
            switch (field) {
                case TIMESTAMP -> {
                    for (int k = 0; k < samplesPerSeries; k++) {
                        series[k] = END_TIMESTAMP - (samplesPerSeries - 1 - k) * INTERVAL_MS + rng.nextInt(20);
                    }
                }
                case LONG_COUNTER -> {
                    long v = rng.nextInt(1_000_000);
                    for (int k = 0; k < samplesPerSeries; k++) {
                        v += rng.nextInt(100);
                        series[k] = v;
                    }
                }
                case LONG_GAUGE -> {
                    final long base = 1_000 + rng.nextInt(9_000);
                    for (int k = 0; k < samplesPerSeries; k++) {
                        series[k] = base + rng.nextInt(201) - 100;
                    }
                }
                case LONG_GAUGE_MIXED_SIGN -> {
                    // Random walk in [-10, 40], like a temperature in whole degrees.
                    long v = rng.nextInt(51) - 10;
                    for (int k = 0; k < samplesPerSeries; k++) {
                        v = Math.clamp(v + rng.nextInt(5) - 2, -10, 40);
                        series[k] = v;
                    }
                }
                case DOUBLE_GAUGE -> {
                    final long baseTenths = 200 + rng.nextInt(100);
                    for (int k = 0; k < samplesPerSeries; k++) {
                        series[k] = NumericUtils.doubleToSortableLong((baseTenths + rng.nextInt(50)) / 10.0);
                    }
                }
                case DOUBLE_GAUGE_MIXED_SIGN -> {
                    // Random walk in [-5.0, 5.0] with one decimal.
                    long tenths = rng.nextInt(101) - 50;
                    for (int k = 0; k < samplesPerSeries; k++) {
                        tenths = Math.clamp(tenths + rng.nextInt(5) - 2, -50, 50);
                        series[k] = NumericUtils.doubleToSortableLong(tenths / 10.0);
                    }
                }
                case DOUBLE_COUNTER -> {
                    long cents = rng.nextInt(1_000_000);
                    for (int k = 0; k < samplesPerSeries; k++) {
                        cents += rng.nextInt(500);
                        series[k] = NumericUtils.doubleToSortableLong(cents / 100.0);
                    }
                }
            }
            for (int k = samplesPerSeries - 1; k >= 0; k--) {
                out[pos++] = series[k];
            }
        }
        return out;
    }
}
