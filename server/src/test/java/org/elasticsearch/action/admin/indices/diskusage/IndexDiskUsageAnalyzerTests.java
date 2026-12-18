/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.admin.indices.diskusage;

import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.CodecUtil;
import org.apache.lucene.codecs.DocValuesFormat;
import org.apache.lucene.codecs.KnnVectorsFormat;
import org.apache.lucene.codecs.PostingsFormat;
import org.apache.lucene.codecs.lucene104.Lucene104Codec;
import org.apache.lucene.codecs.lucene90.Lucene90DocValuesFormat;
import org.apache.lucene.codecs.lucene99.Lucene99HnswVectorsFormat;
import org.apache.lucene.codecs.perfield.PerFieldDocValuesFormat;
import org.apache.lucene.codecs.perfield.PerFieldKnnVectorsFormat;
import org.apache.lucene.codecs.perfield.PerFieldPostingsFormat;
import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.BinaryPoint;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.FieldType;
import org.apache.lucene.document.IntPoint;
import org.apache.lucene.document.KnnByteVectorField;
import org.apache.lucene.document.KnnFloatVectorField;
import org.apache.lucene.document.LatLonShape;
import org.apache.lucene.document.LongPoint;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.SortedNumericDocValuesField;
import org.apache.lucene.document.SortedSetDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.IndexCommit;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.index.VectorSimilarityFunction;
import org.apache.lucene.search.ConstantScoreScorer;
import org.apache.lucene.search.ConstantScoreWeight;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryVisitor;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Scorer;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Weight;
import org.apache.lucene.search.suggest.document.Completion104PostingsFormat;
import org.apache.lucene.search.suggest.document.SuggestField;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.tests.geo.GeoTestUtil;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.StringHelper;
import org.elasticsearch.columnar.ColumNARDocValuesFormat;
import org.elasticsearch.columnar.ColumnarFieldType;
import org.elasticsearch.columnar.FormatVersion;
import org.elasticsearch.columnar.numeric.NumericBinaryPayload;
import org.elasticsearch.columnar.numeric.NumericPipeline;
import org.elasticsearch.columnar.string.DictionaryPolicy;
import org.elasticsearch.columnar.string.StringBinaryPayload;
import org.elasticsearch.columnar.string.StringColumnOptions;
import org.elasticsearch.columnar.string.SummaryPolicy;
import org.elasticsearch.columnar.substrate.ChunkBounds;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.index.codec.Elasticsearch96Codec;
import org.elasticsearch.index.codec.bloomfilter.ES94BloomFilterDocValuesFormat;
import org.elasticsearch.index.codec.bwc.Elasticsearch93Lucene104Codec;
import org.elasticsearch.index.codec.postings.ES812PostingsFormat;
import org.elasticsearch.index.codec.tsdb.es819.ES819TSDBDocValuesFormat;
import org.elasticsearch.index.codec.tsdb.es95.ES95TSDBDocValuesFormat;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.store.LuceneFilesExtensions;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

import static org.elasticsearch.index.codec.vectors.VectorTestUtils.randomFloatVector;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;

public class IndexDiskUsageAnalyzerTests extends ESTestCase {
    private static final int DEFAULT_VECTOR_DIMENSION = 128;

    protected static Directory createNewDirectory() {
        final Directory dir = LuceneTestCase.newDirectory();
        if (randomBoolean()) {
            return new FilterDirectory(dir) {
                @Override
                public void close() throws IOException {
                    try {
                        analyzeDiskUsageAfterDeleteRandomDocuments(dir);
                    } finally {
                        super.close();
                    }
                }
            };
        } else {
            return dir;
        }
    }

    public void testStoredFields() throws Exception {
        try (Directory dir = createNewDirectory()) {
            final CodecMode codec = randomFrom(CodecMode.values());
            indexRandomly(dir, codec, between(100, 1000), doc -> {
                final double ratio = randomDouble();
                if (ratio <= 0.33) {
                    doc.add(new StoredField("sf1", randomAlphaOfLength(5)));
                }
                if (ratio <= 0.67) {
                    doc.add(new StoredField("sf2", randomAlphaOfLength(5)));
                }
                doc.add(new StoredField("sf3", randomAlphaOfLength(5)));
            });
            final IndexDiskUsageStats stats = IndexDiskUsageAnalyzer.analyze(testShardId(), lastCommit(dir), () -> {});
            final IndexDiskUsageStats perField = collectPerFieldStats(dir);
            assertFieldStats(
                "total",
                "stored field",
                stats.total().getStoredFieldBytes(),
                perField.total().getStoredFieldBytes(),
                0.01,
                1024
            );

            assertFieldStats(
                "sf1",
                "stored field",
                stats.getFields().get("sf1").getStoredFieldBytes(),
                stats.total().getStoredFieldBytes() / 6,
                0.01,
                512
            );

            assertFieldStats(
                "sf2",
                "stored field",
                stats.getFields().get("sf2").getStoredFieldBytes(),
                stats.total().getStoredFieldBytes() / 3,
                0.01,
                512
            );

            assertFieldStats(
                "sf3",
                "stored field",
                stats.getFields().get("sf3").getStoredFieldBytes(),
                stats.total().getStoredFieldBytes() / 2,
                0.01,
                512
            );
        }
    }

    public void testTermVectors() throws Exception {
        try (Directory dir = createNewDirectory()) {
            final CodecMode codec = randomFrom(CodecMode.values());
            indexRandomly(dir, codec, between(100, 1000), doc -> {
                final FieldType fieldType = randomTermVectorsFieldType();
                final double ratio = randomDouble();
                if (ratio <= 0.25) {
                    doc.add(new Field("v1", randomAlphaOfLength(5), fieldType));
                }
                if (ratio <= 0.50) {
                    doc.add(new Field("v2", randomAlphaOfLength(5), fieldType));
                }
                doc.add(new Field("v3", randomAlphaOfLength(5), fieldType));
            });
            final IndexDiskUsageStats stats = IndexDiskUsageAnalyzer.analyze(testShardId(), lastCommit(dir), () -> {});
            final IndexDiskUsageStats perField = collectPerFieldStats(dir);
            logger.info("--> stats {} per field {}", stats, perField);
            assertFieldStats(
                "total",
                "term vectors",
                stats.total().getTermVectorsBytes(),
                perField.total().getTermVectorsBytes(),
                0.01,
                1024
            );
            assertFieldStats(
                "v1",
                "term vectors",
                stats.getFields().get("v1").getTermVectorsBytes(),
                stats.total().getTermVectorsBytes() / 7,
                0.01,
                512
            );
            assertFieldStats(
                "v2",
                "term vectors",
                stats.getFields().get("v2").getTermVectorsBytes(),
                stats.total().getTermVectorsBytes() * 2 / 7,
                0.01,
                512
            );
            assertFieldStats(
                "v3",
                "term vectors",
                stats.getFields().get("v3").getTermVectorsBytes(),
                stats.total().getTermVectorsBytes() * 4 / 7,
                0.01,
                512
            );
        }
    }

    public void testBinaryPoints() throws Exception {
        try (Directory dir = createNewDirectory()) {
            final CodecMode codec = randomFrom(CodecMode.values());
            indexRandomly(dir, codec, between(100, 1000), doc -> {
                final double ratio = randomDouble();
                if (ratio <= 0.25) {
                    doc.add(new BinaryPoint("pt1", randomAlphaOfLength(5).getBytes(StandardCharsets.UTF_8)));
                }
                if (ratio <= 0.50) {
                    doc.add(new BinaryPoint("pt2", randomAlphaOfLength(5).getBytes(StandardCharsets.UTF_8)));
                }
                doc.add(new BinaryPoint("pt3", randomAlphaOfLength(5).getBytes(StandardCharsets.UTF_8)));
            });
            final IndexDiskUsageStats stats = IndexDiskUsageAnalyzer.analyze(testShardId(), lastCommit(dir), () -> {});
            final IndexDiskUsageStats perField = collectPerFieldStats(dir);
            logger.info("--> stats {} per field {}", stats, perField);
            assertFieldStats("total", "points", stats.total().getPointsBytes(), perField.total().getPointsBytes(), 0.01, 1024);
            assertFieldStats("pt1", "points", stats.getFields().get("pt1").getPointsBytes(), stats.total().getPointsBytes() / 7, 0.01, 512);
            assertFieldStats(
                "pt2",
                "points",
                stats.getFields().get("pt2").getPointsBytes(),
                stats.total().getPointsBytes() * 2 / 7,
                0.01,
                512
            );
            assertFieldStats(
                "pt3",
                "points",
                stats.getFields().get("pt3").getPointsBytes(),
                stats.total().getPointsBytes() * 4 / 7,
                0.01,
                512
            );
        }
    }

    public void testKnnVectors() throws Exception {
        try (Directory dir = createNewDirectory()) {
            final CodecMode codec = randomFrom(CodecMode.values());
            VectorSimilarityFunction similarity = randomFrom(VectorSimilarityFunction.values());
            int numDocs = between(1000, 5000);
            int dimension = between(10, 200);
            DenseVectorFieldMapper.ElementType elementType = randomFrom(DenseVectorFieldMapper.ElementType.values());

            if (elementType == DenseVectorFieldMapper.ElementType.FLOAT) {
                indexRandomly(dir, codec, numDocs, doc -> {
                    float[] vector = randomFloatVector(dimension);
                    doc.add(new KnnFloatVectorField("vector", vector, similarity));
                });
            } else {
                indexRandomly(dir, codec, numDocs, doc -> {
                    byte[] vector = new byte[dimension];
                    random().nextBytes(vector);
                    doc.add(new KnnByteVectorField("vector", vector, similarity));
                });
            }
            final IndexDiskUsageStats stats = IndexDiskUsageAnalyzer.analyze(testShardId(), lastCommit(dir), () -> {});
            logger.info("--> stats {}", stats);

            // expected size of flat vector data
            long dataBytes = elementType == DenseVectorFieldMapper.ElementType.FLOAT
                ? ((long) numDocs * dimension * Float.BYTES)
                : ((long) numDocs * dimension);
            long indexBytesEstimate = (long) numDocs * (Lucene99HnswVectorsFormat.DEFAULT_MAX_CONN / 5); // rough size of HNSW graph
            assertThat("numDocs=" + numDocs + ";dimension=" + dimension, stats.total().getKnnVectorsBytes(), greaterThan(dataBytes));
            long connectionOverhead = stats.total().getKnnVectorsBytes() - dataBytes;
            assertThat("numDocs=" + numDocs, connectionOverhead, greaterThan(indexBytesEstimate));
        }
    }

    public void testTriangle() throws Exception {
        try (Directory dir = createNewDirectory()) {
            final CodecMode codec = randomFrom(CodecMode.values());
            indexRandomly(dir, codec, between(100, 1000), doc -> {
                final double ratio = randomDouble();
                if (ratio <= 0.25) {
                    addFieldsToDoc(
                        doc,
                        LatLonShape.createIndexableFields("triangle_1", GeoTestUtil.nextLatitude(), GeoTestUtil.nextLongitude())
                    );
                }
                if (ratio <= 0.50) {
                    addFieldsToDoc(
                        doc,
                        LatLonShape.createIndexableFields("triangle_2", GeoTestUtil.nextLatitude(), GeoTestUtil.nextLongitude())
                    );
                }
                addFieldsToDoc(
                    doc,
                    LatLonShape.createIndexableFields("triangle_3", GeoTestUtil.nextLatitude(), GeoTestUtil.nextLongitude())
                );
            });
            final IndexDiskUsageStats stats = IndexDiskUsageAnalyzer.analyze(testShardId(), lastCommit(dir), () -> {});
            final IndexDiskUsageStats perField = collectPerFieldStats(dir);
            logger.info("--> stats {} per field {}", stats, perField);
            assertFieldStats("total", "points", stats.total().getPointsBytes(), perField.total().getPointsBytes(), 0.01, 2048);
            assertFieldStats(
                "triangle_1",
                "points",
                stats.getFields().get("triangle_1").getPointsBytes(),
                stats.total().getPointsBytes() / 7,
                0.01,
                2048
            );
            assertFieldStats(
                "triangle_2",
                "triangle",
                stats.getFields().get("triangle_2").getPointsBytes(),
                stats.total().getPointsBytes() * 2 / 7,
                0.01,
                2048
            );
            assertFieldStats(
                "triangle_3",
                "triangle",
                stats.getFields().get("triangle_3").getPointsBytes(),
                stats.total().getPointsBytes() * 4 / 7,
                0.01,
                2048
            );
        }
    }

    public void testCompletionField() throws Exception {
        IndexWriterConfig config = new IndexWriterConfig().setCommitOnClose(true)
            .setUseCompoundFile(false)
            .setCodec(new Lucene104Codec(Lucene104Codec.Mode.BEST_SPEED) {
                @Override
                public PostingsFormat getPostingsFormatForField(String field) {
                    if (field.startsWith("suggest_")) {
                        return new Completion104PostingsFormat();
                    } else {
                        return super.postingsFormat();
                    }
                }
            });

        try (Directory dir = createNewDirectory()) {
            float docsWithSuggest1FieldRatio;
            try (IndexWriter writer = new IndexWriter(dir, config)) {
                int numDocs = randomIntBetween(100, 1000);
                int numDocsWithSuggest1Field = 0;
                for (int i = 0; i < numDocs; i++) {
                    final Document doc = new Document();
                    if (randomDouble() < 0.5) {
                        numDocsWithSuggest1Field++;
                        doc.add(new SuggestField("suggest_1", randomAlphaOfLength(10), randomIntBetween(1, 20)));
                    }
                    doc.add(new SuggestField("suggest_2", randomAlphaOfLength(10), randomIntBetween(1, 20)));
                    writer.addDocument(doc);
                }
                docsWithSuggest1FieldRatio = (float) numDocsWithSuggest1Field / (numDocs + numDocsWithSuggest1Field);
            }
            final IndexDiskUsageStats stats = IndexDiskUsageAnalyzer.analyze(testShardId(), lastCommit(dir), () -> {});
            assertFieldStats(
                "suggest_1",
                "inverted_index",
                stats.getFields().get("suggest_1").getInvertedIndexBytes(),
                (long) (stats.total().totalBytes() * docsWithSuggest1FieldRatio),
                0.05,
                2048
            );

            assertFieldStats(
                "suggest_2",
                "inverted_index",
                stats.getFields().get("suggest_2").getInvertedIndexBytes(),
                (long) (stats.total().totalBytes() * (1 - docsWithSuggest1FieldRatio)),
                0.05,
                2048
            );

            final IndexDiskUsageStats perField = collectPerFieldStats(dir);
            assertFieldStats(
                "suggest_1",
                "inverted_index",
                stats.getFields().get("suggest_1").getInvertedIndexBytes(),
                perField.getFields().get("suggest_1").getInvertedIndexBytes(),
                0.05,
                2048
            );

            assertFieldStats(
                "suggest_2",
                "inverted_index",
                stats.getFields().get("suggest_2").getInvertedIndexBytes(),
                perField.getFields().get("suggest_2").getInvertedIndexBytes(),
                0.05,
                2048
            );
        }
    }

    public void testMixedFields() throws Exception {
        final int expectedBloomFilterSize = Math.toIntExact(ByteSizeValue.ofKb(1).getBytes());
        try (Directory dir = createNewDirectory()) {
            CodecMode codecMode = randomFrom(CodecMode.values());
            final Codec codec = new CodecWithBloomFilter(codecMode.mode(), expectedBloomFilterSize);
            indexRandomly(dir, codec, between(100, 1000), IndexDiskUsageAnalyzerTests::addRandomFields);
            final IndexDiskUsageStats stats = IndexDiskUsageAnalyzer.analyze(testShardId(), lastCommit(dir), () -> {});
            logger.info("--> stats {}", stats);
            try (Directory perFieldDir = createNewDirectory()) {
                rewriteIndexWithPerFieldCodec(dir, codecMode, perFieldDir);
                final IndexDiskUsageStats perFieldStats = collectPerFieldStats(perFieldDir);
                assertStats(stats, perFieldStats);
                assertStats(IndexDiskUsageAnalyzer.analyze(testShardId(), lastCommit(perFieldDir), () -> {}), perFieldStats);
            }
        }
    }

    public void testDocValuesFieldWithDocValueSkippers() throws Exception {
        try (Directory dir = createNewDirectory()) {
            var codecMode = randomFrom(CodecMode.values());
            indexRandomly(dir, codecMode, between(100, 1000), doc -> addRandomDocValuesField(doc, true));
            final IndexDiskUsageStats stats = IndexDiskUsageAnalyzer.analyze(testShardId(), lastCommit(dir), () -> {});
            assertThat(stats.total().getDocValuesSkipperBytes(), greaterThan(0L));
            logger.info("--> stats {}", stats);
            try (Directory perFieldDir = createNewDirectory()) {
                rewriteIndexWithPerFieldCodec(dir, codecMode, perFieldDir);
                final IndexDiskUsageStats perFieldStats = collectPerFieldStats(perFieldDir);
                assertStats(stats, perFieldStats);
                assertStats(IndexDiskUsageAnalyzer.analyze(testShardId(), lastCommit(perFieldDir), () -> {}), perFieldStats);
            }
        }
    }

    public void testDocValuesSkipperBytesReportedSeparately() throws Exception {
        assertSkipperBytesReportedSeparately(between(500, 2000));
    }

    public void testDocValuesSkipperBytesWithFullUpperIntervals() throws Exception {
        // 512 documents fill whole upper-level skip intervals, which is where the final intervals are easiest to miss
        assertSkipperBytesReportedSeparately(512);
    }

    /**
     * The TSDB doc values formats report field sizes from their metadata, so their analyzed sizes must add up to their
     * doc values files on disk, apart from the headers and footers that belong to no field. A field in a format that
     * cannot do this shares the segment, and must still be analyzed by reading its values.
     */
    public void testTsdbDocValuesSizesComeFromMetadata() throws Exception {
        final DocValuesFormat tsdbFormat = randomFrom(new ES819TSDBDocValuesFormat(), new ES95TSDBDocValuesFormat());
        final DocValuesFormat luceneFormat = new Lucene90DocValuesFormat();
        final String luceneField = "lucene_ndv";
        final Codec codec = new Elasticsearch93Lucene104Codec() {
            @Override
            public DocValuesFormat getDocValuesFormatForField(String field) {
                return field.equals(luceneField) ? luceneFormat : tsdbFormat;
            }
        };
        try (Directory dir = createNewDirectory()) {
            final IndexWriterConfig config = new IndexWriterConfig().setCommitOnClose(true).setUseCompoundFile(false).setCodec(codec);
            try (IndexWriter writer = new IndexWriter(dir, config)) {
                for (int i = between(100, 1000); i > 0; i--) {
                    final Document doc = new Document();
                    addRandomDocValuesField(doc, true);
                    doc.add(new NumericDocValuesField(luceneField, randomLong()));
                    writer.addDocument(doc);
                }
            }
            final IndexDiskUsageStats stats = IndexDiskUsageAnalyzer.analyze(testShardId(), lastCommit(dir), () -> {});

            final long luceneFileBytes = formatFileBytes(dir, luceneFormat, "dvd", "dvm");
            final long luceneAnalyzedBytes = stats.getFields().get(luceneField).getDocValuesBytes();
            assertThat(luceneAnalyzedBytes, greaterThan(0L));
            assertThat(luceneAnalyzedBytes, lessThanOrEqualTo(luceneFileBytes));

            long tsdbDocValuesBytes = 0;
            long tsdbSkipperBytes = 0;
            for (var field : stats.getFields().entrySet()) {
                if (field.getKey().equals(luceneField) == false) {
                    tsdbDocValuesBytes += field.getValue().getDocValuesBytes();
                    tsdbSkipperBytes += field.getValue().getDocValuesSkipperBytes();
                }
            }
            assertThat(tsdbSkipperBytes, greaterThan(0L));
            assertUnattributedBytes(formatFileBytes(dir, tsdbFormat, "dvd", "dvm"), tsdbDocValuesBytes);
            assertUnattributedBytes(formatFileBytes(dir, tsdbFormat, "dvs"), tsdbSkipperBytes);
        }
    }

    private record ColumnarUsage(long fileBytes, long docValuesBytes) {}

    /**
     * A ColumNAR column reports its size from its metadata, so the analyzed sizes of its fields must add up to the format's
     * files, apart from the headers and footers that belong to no field. Its skip index is not a Lucene skipper, so its bytes
     * are doc values bytes of the field and no skipper bytes are reported. A field of another format shares the segment.
     *
     * <p>The same documents are written twice, the second time without the vocabulary summary of {@code columnar_string}. The
     * summary is stored apart from the values, so the files must be larger with it, which shows that it is written, and the
     * analyzed size must grow by exactly as much, which shows that it is counted.
     */
    public void testColumnarDocValuesSizesComeFromMetadata() throws Exception {
        final int numDocs = between(3000, 4000);
        final long[][] longValues = new long[numDocs][];
        final List<List<BytesRef>> terms = new ArrayList<>(numDocs);
        for (int i = 0; i < numDocs; i++) {
            longValues[i] = new long[] { randomLong(), randomLong() };
            terms.add(List.of(new BytesRef(randomFrom("a", "b", "c")), new BytesRef(randomAlphaOfLength(20))));
        }
        final long[] luceneValues = randomLongs(numDocs);

        final StringColumnOptions withSummary = StringColumnOptions.DEFAULT;
        final StringColumnOptions withoutSummary = withSummary.withPolicies(StringColumnOptions.DEFAULT_DICTIONARY, SummaryPolicy.NONE);
        final ColumnarUsage with = indexAndAnalyzeColumnar(withSummary, longValues, terms, luceneValues);
        final ColumnarUsage without = indexAndAnalyzeColumnar(withoutSummary, longValues, terms, luceneValues);

        assertThat("the summary of columnar_string is written", with.fileBytes(), greaterThan(without.fileBytes()));
        assertThat(
            "and counted, to the byte",
            with.docValuesBytes() - without.docValuesBytes(),
            equalTo(with.fileBytes() - without.fileBytes())
        );
    }

    private static long[] randomLongs(int count) {
        final long[] values = new long[count];
        for (int i = 0; i < count; i++) {
            values[i] = randomLong();
        }
        return values;
    }

    /**
     * Writes {@code columnar_long}, {@code columnar_string} with {@code termsOptions}, a sorted plain {@code columnar_string_sorted}
     * and a Lucene field, checks what the analyzer reports for them, and answers what the ColumNAR files and fields come to.
     */
    private ColumnarUsage indexAndAnalyzeColumnar(
        StringColumnOptions termsOptions,
        long[][] longValues,
        List<List<BytesRef>> terms,
        long[] luceneValues
    ) throws Exception {
        final StringColumnOptions.Sizes defaultSizes = StringColumnOptions.DEFAULT.sizes();
        // Small chunks, so that the skip index over the sorted values holds many entries.
        final StringColumnOptions.Sizes smallChunks = new StringColumnOptions.Sizes(
            defaultSizes.valuesPerBlock(),
            ChunkBounds.ofBytes(1024),
            defaultSizes.escapeChunks(),
            defaultSizes.packedOrdinalBlockSize(),
            defaultSizes.compressedOrdinalBlockSize(),
            defaultSizes.escapeRankBlockSize(),
            defaultSizes.slotCountsBlockSize(),
            defaultSizes.lengthBlockSize()
        );
        final StringColumnOptions plainWithSkipper = StringColumnOptions.DEFAULT.withPolicies(DictionaryPolicy.NONE, SummaryPolicy.NONE)
            .withSizes(smallChunks)
            .withPlainSkipIndex(true);
        final ColumNARDocValuesFormat columnarFormat = new ColumNARDocValuesFormat(
            (fieldName, type) -> NumericPipeline::defaultPipeline,
            field -> field.name.startsWith("columnar_string") ? ColumnarFieldType.STRING : ColumnarFieldType.LONG,
            ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
            (fieldName, type) -> fieldName.equals("columnar_string_sorted") ? plainWithSkipper : termsOptions,
            FormatVersion.CURRENT
        );
        final DocValuesFormat luceneFormat = new Lucene90DocValuesFormat();
        final String luceneField = "lucene_ndv";
        final Codec codec = new Elasticsearch93Lucene104Codec() {
            @Override
            public DocValuesFormat getDocValuesFormatForField(String field) {
                return field.startsWith("columnar_") ? columnarFormat : luceneFormat;
            }
        };
        final FieldType binary = new FieldType();
        binary.setDocValuesType(DocValuesType.BINARY);
        binary.freeze();
        final BytesRefBuilder numericBuilder = new BytesRefBuilder();
        final StringBinaryPayload.Builder stringBuilder = new StringBinaryPayload.Builder();
        final String padding = "x".repeat(80);
        try (Directory dir = createNewDirectory()) {
            final IndexWriterConfig config = new IndexWriterConfig().setCommitOnClose(true).setUseCompoundFile(false).setCodec(codec);
            try (IndexWriter writer = new IndexWriter(dir, config)) {
                for (int i = 0; i < longValues.length; i++) {
                    final Document doc = new Document();
                    doc.add(
                        new Field(
                            "columnar_long",
                            BytesRef.deepCopyOf(NumericBinaryPayload.encode(longValues[i], 2, numericBuilder)),
                            binary
                        )
                    );
                    doc.add(new Field("columnar_string", BytesRef.deepCopyOf(stringBuilder.encode(terms.get(i))), binary));
                    final BytesRef sorted = new BytesRef(String.format(Locale.ROOT, "value-%08d-%s", i, padding));
                    doc.add(new Field("columnar_string_sorted", BytesRef.deepCopyOf(stringBuilder.encode(List.of(sorted))), binary));
                    doc.add(new NumericDocValuesField(luceneField, luceneValues[i]));
                    writer.addDocument(doc);
                }
            }
            final IndexDiskUsageStats stats = IndexDiskUsageAnalyzer.analyze(testShardId(), lastCommit(dir), () -> {});

            final long luceneAnalyzedBytes = stats.getFields().get(luceneField).getDocValuesBytes();
            assertThat(luceneAnalyzedBytes, greaterThan(0L));
            assertThat(luceneAnalyzedBytes, lessThanOrEqualTo(formatFileBytes(dir, luceneFormat, "dvd", "dvm")));

            long columnarBytes = 0;
            for (var field : stats.getFields().entrySet()) {
                if (field.getKey().startsWith("columnar_")) {
                    assertThat(field.getKey(), field.getValue().getDocValuesSkipperBytes(), equalTo(0L));
                    columnarBytes += field.getValue().getDocValuesBytes();
                }
            }
            final String[] columnarExtensions = { "cnd", "cnm", "cns", "cna", "cnl", "cnn" };
            final long columnarFileBytes = formatFileBytes(dir, columnarFormat, columnarExtensions);
            // What no column owns is the header and the footer of each file, and the marker that ends the metadata.
            final long endOfMetadataMarker = Integer.BYTES;
            assertThat(
                columnarBytes,
                equalTo(columnarFileBytes - framingBytes(dir, columnarFormat, columnarExtensions) - endOfMetadataMarker)
            );
            assertThat(
                "the skip index is written",
                formatFileBytes(dir, columnarFormat, "cns"),
                greaterThan(framingBytes(dir, columnarFormat, "cns"))
            );
            return new ColumnarUsage(columnarFileBytes, columnarBytes);
        }
    }

    /** The Bloom filters of a ColumNAR column sit in a file a scan of its values never reads, so they are reported on their own. */
    public void testColumnarMembershipFiltersAreReportedAsBloomFilterBytes() throws Exception {
        final StringColumnOptions.Sizes defaults = StringColumnOptions.DEFAULT_SIZES;
        final StringColumnOptions.Sizes sizes = new StringColumnOptions.Sizes(
            defaults.valuesPerBlock(),
            new ChunkBounds(4096, 256),
            defaults.escapeChunks(),
            defaults.packedOrdinalBlockSize(),
            defaults.compressedOrdinalBlockSize(),
            defaults.escapeRankBlockSize(),
            defaults.slotCountsBlockSize(),
            defaults.lengthBlockSize()
        );
        final String filtered = "filtered";
        final String unfiltered = "unfiltered";
        final StringColumnOptions plain = StringColumnOptions.DEFAULT.withPolicies(DictionaryPolicy.NONE, SummaryPolicy.NONE)
            .withSizes(sizes);
        final DocValuesFormat columnar = new ColumNARDocValuesFormat(
            (field, type) -> NumericPipeline::defaultPipeline,
            field -> ColumnarFieldType.STRING,
            ColumNARDocValuesFormat.DEFAULT_BLOCK_SIZE,
            (field, type) -> field.equals(filtered) ? plain.withMembershipFilter(10) : plain,
            FormatVersion.CURRENT
        );
        final Codec codec = new Elasticsearch96Codec() {
            @Override
            public DocValuesFormat getDocValuesFormatForField(String field) {
                return columnar;
            }
        };
        final FieldType type = new FieldType();
        type.setDocValuesType(DocValuesType.BINARY);
        type.freeze();
        try (Directory dir = createNewDirectory()) {
            final IndexWriterConfig config = new IndexWriterConfig().setCommitOnClose(true).setUseCompoundFile(false).setCodec(codec);
            // TODO: LUCENE11 (https://github.com/elastic/elasticsearch/issues/163164):
            // flush may pack .cfs under Lucene's 64MB default; need a 0-byte CompoundFormat cutoff
            codec.compoundFormat().setShouldUseCompoundFile(false);
            try (IndexWriter writer = new IndexWriter(dir, config)) {
                for (int i = between(3000, 6000); i > 0; i--) {
                    final Document doc = new Document();
                    final BytesRef payload = BytesRef.deepCopyOf(
                        new StringBinaryPayload.Builder().encode(List.of(new BytesRef(randomAlphaOfLength(16))))
                    );
                    doc.add(new Field(filtered, payload, type));
                    doc.add(new Field(unfiltered, payload, type));
                    writer.addDocument(doc);
                }
            }
            final IndexDiskUsageStats stats = IndexDiskUsageAnalyzer.analyze(testShardId(), lastCommit(dir), () -> {});
            final long skipIndexBytes = formatFileBytes(dir, columnar, "cns");
            final long reported = stats.getFields().get(filtered).getBloomFilterBytes();
            assertThat(reported, greaterThan(0L));
            assertThat(reported, lessThanOrEqualTo(skipIndexBytes));
            assertEquals(0L, stats.getFields().get(unfiltered).getBloomFilterBytes());
            assertThat(stats.getFields().get(filtered).getDocValuesBytes(), greaterThan(0L));
            // Both fields hold the same values, so apart from the few bytes of metadata that name the filters, the filtered one is
            // no larger once its filters are reported on their own.
            final long extra = stats.getFields().get(filtered).getDocValuesBytes() - stats.getFields().get(unfiltered).getDocValuesBytes();
            assertThat("the filters are not counted twice", extra, lessThanOrEqualTo(64L));
        }
    }

    private static long formatFileBytes(Directory dir, DocValuesFormat format, String... extensions) throws IOException {
        long bytes = 0;
        for (String file : dir.listAll()) {
            if (file.contains("_" + format.getName() + "_") && List.of(extensions).contains(IndexFileNames.getExtension(file))) {
                bytes += dir.fileLength(file);
            }
        }
        return bytes;
    }

    /** The bytes of those files of {@code format} that no field owns, which are their headers and their footers. */
    private static long framingBytes(Directory dir, DocValuesFormat format, String... extensions) throws IOException {
        long bytes = 0;
        for (String file : dir.listAll()) {
            if (file.contains("_" + format.getName() + "_") && List.of(extensions).contains(IndexFileNames.getExtension(file))) {
                bytes += indexHeaderLength(dir, file) + CodecUtil.footerLength();
            }
        }
        return bytes;
    }

    /** The length of the index header at the start of {@code file}, which is read from the file as its codec name and suffix vary. */
    private static long indexHeaderLength(Directory dir, String file) throws IOException {
        try (IndexInput in = dir.openInput(file, IOContext.READONCE)) {
            CodecUtil.readBEInt(in);
            in.readString();
            CodecUtil.readBEInt(in);
            in.skipBytes(StringHelper.ID_LENGTH);
            in.skipBytes(Byte.toUnsignedInt(in.readByte()));
            return in.getFilePointer();
        }
    }

    /** Headers, footers and end markers belong to no field, so the files hold slightly more than the fields report. */
    private static void assertUnattributedBytes(long fileBytes, long analyzedBytes) {
        assertUnattributedBytes(fileBytes, analyzedBytes, 512);
    }

    private static void assertUnattributedBytes(long fileBytes, long analyzedBytes, long maxUnattributedBytes) {
        assertThat(fileBytes - analyzedBytes, greaterThanOrEqualTo(0L));
        assertThat(fileBytes - analyzedBytes, lessThan(maxUnattributedBytes));
    }

    private void assertSkipperBytesReportedSeparately(int numDocs) throws Exception {
        final CodecMode codecMode = randomFrom(CodecMode.values());
        final long[] values = new long[numDocs];
        for (int i = 0; i < numDocs; i++) {
            values[i] = random().nextInt(1024);
        }
        final NumericFieldUsage withSkipper = analyzeNumericField(codecMode, values, true);
        final NumericFieldUsage withoutSkipper = analyzeNumericField(codecMode, values, false);

        assertThat(withoutSkipper.analyzed().getDocValuesSkipperBytes(), equalTo(0L));
        assertThat(withoutSkipper.analyzed().getDocValuesBytes(), greaterThan(0L));
        assertThat(withSkipper.analyzed().getDocValuesSkipperBytes(), greaterThan(0L));
        // every leaf interval has a record of at least a level byte plus max/min doc id, max/min value and doc count
        final long minRecordBytes = 1 + 2 * Integer.BYTES + 2 * Long.BYTES + Integer.BYTES;
        assertThat(
            withSkipper.analyzed().getDocValuesSkipperBytes(),
            greaterThanOrEqualTo((numDocs / SMALL_SKIP_INTERVAL) * minRecordBytes)
        );
        // identical values must give the same doc values size whether or not the skipper exists
        assertThat(withSkipper.analyzed().getDocValuesBytes(), greaterThan(0L));
        assertThat(withSkipper.analyzed().getDocValuesBytes(), equalTo(withoutSkipper.analyzed().getDocValuesBytes()));
        // the only difference between the two files on disk is the skipper, so that is the independent expected size
        final long expectedSkipperBytes = withSkipper.onDisk().getDocValuesBytes() - withoutSkipper.onDisk().getDocValuesBytes();
        assertFieldStats("ndv", "skipper", withSkipper.analyzed().getDocValuesSkipperBytes(), expectedSkipperBytes, 0.01, 256);
    }

    private record NumericFieldUsage(IndexDiskUsageStats.PerFieldDiskUsage analyzed, IndexDiskUsageStats.PerFieldDiskUsage onDisk) {}

    private NumericFieldUsage analyzeNumericField(CodecMode codecMode, long[] values, boolean withSkipper) throws Exception {
        try (Directory dir = createNewDirectory()) {
            final int[] next = { 0 };
            indexRandomly(dir, new CodecWithSmallSkipInterval(codecMode.mode()), values.length, doc -> {
                final long value = values[next[0]++];
                doc.add(withSkipper ? NumericDocValuesField.indexedField("ndv", value) : new NumericDocValuesField("ndv", value));
            });
            final IndexDiskUsageStats analyzed = IndexDiskUsageAnalyzer.analyze(testShardId(), lastCommit(dir), () -> {});
            final IndexDiskUsageStats onDisk = collectPerFieldStats(dir);
            return new NumericFieldUsage(analyzed.getFields().get("ndv"), onDisk.getFields().get("ndv"));
        }
    }

    public void testBloomFilter() throws Exception {
        final String bloomFilterField = "bloom_filter";
        // Between 32b and 64kb
        final int bloomFilterSize = 1 << randomIntBetween(5, 16);
        try (Directory dir = createNewDirectory()) {
            int numDocs = between(100, 1000);
            final Codec codec = new CodecWithBloomFilter(randomFrom(CodecMode.values()).mode(), bloomFilterSize);

            indexRandomly(dir, codec, numDocs, IndexDiskUsageAnalyzerTests::addRandomBloomFilterField);

            final IndexDiskUsageStats stats = IndexDiskUsageAnalyzer.analyze(testShardId(), lastCommit(dir), () -> {});
            IndexDiskUsageStats.PerFieldDiskUsage bloomFieldUsage = stats.getFields().get(BloomFilterField.NAME);
            assertThat(bloomFieldUsage, notNullValue());
            assertFieldStats(
                bloomFilterField,
                "bloom_filter",
                stats.getFields().get(bloomFilterField).getBloomFilterBytes(),
                bloomFilterSize,
                0,
                0
            );
        }
    }

    private static void addFieldsToDoc(Document doc, IndexableField[] fields) {
        for (IndexableField field : fields) {
            doc.add(field);
        }
    }

    enum CodecMode {
        BEST_SPEED {
            @Override
            Lucene104Codec.Mode mode() {
                return Lucene104Codec.Mode.BEST_SPEED;
            }
        },

        BEST_COMPRESSION {
            @Override
            Lucene104Codec.Mode mode() {
                return Lucene104Codec.Mode.BEST_COMPRESSION;
            }
        };

        abstract Lucene104Codec.Mode mode();
    }

    static void indexRandomly(Directory directory, CodecMode codecMode, int numDocs, Consumer<Document> addFields) throws IOException {
        indexRandomly(directory, new Lucene104Codec(codecMode.mode()), numDocs, addFields);
    }

    static void indexRandomly(Directory directory, Codec codec, int numDocs, Consumer<Document> addFields) throws IOException {
        IndexWriterConfig config = new IndexWriterConfig().setCommitOnClose(true).setUseCompoundFile(randomBoolean()).setCodec(codec);
        try (IndexWriter writer = new IndexWriter(directory, config)) {
            for (int i = 0; i < numDocs; i++) {
                final Document doc = new Document();
                addFields.accept(doc);
                writer.addDocument(doc);
            }
        }
    }

    static void addRandomDocValuesField(Document doc, boolean indexed) {
        if (randomBoolean()) {
            int val = random().nextInt(1024);
            doc.add(indexed ? NumericDocValuesField.indexedField("ndv", val) : new NumericDocValuesField("ndv", val));
        }
        if (randomBoolean() && indexed == false) {
            doc.add(new BinaryDocValuesField("bdv", new BytesRef(randomAlphaOfLength(3))));
        }
        if (randomBoolean()) {
            var value = new BytesRef(randomAlphaOfLength(3));
            doc.add(indexed ? SortedDocValuesField.indexedField("sdv", value) : new SortedDocValuesField("sdv", value));
        }
        int numValues = random().nextInt(5);
        for (int i = 0; i < numValues; ++i) {
            var value = new BytesRef(randomAlphaOfLength(3));
            doc.add(indexed ? SortedSetDocValuesField.indexedField("ssdv", value) : new SortedSetDocValuesField("ssdv", value));
        }
        numValues = random().nextInt(5);
        for (int i = 0; i < numValues; ++i) {
            int value = random().nextInt(1024);
            doc.add(indexed ? SortedNumericDocValuesField.indexedField("sndv", value) : new SortedNumericDocValuesField("sndv", value));
        }
    }

    static void addRandomPostings(Document doc) {
        for (IndexOptions opts : IndexOptions.values()) {
            if (opts == IndexOptions.NONE) {
                continue;
            }
            FieldType ft = new FieldType();
            ft.setIndexOptions(opts);
            ft.freeze();
            final int numFields = random().nextInt(5);
            // A DOCS_AND_CUSTOM_FREQS field is rejected if the same term appears twice.
            // The default analyzer lowercases values, so random values can produce duplicates.
            final Set<String> terms = new HashSet<>();
            for (int j = 0; j < numFields; ++j) {
                String value;
                do {
                    value = randomAlphaOfLength(5);
                } while (terms.add(value.toLowerCase(Locale.ROOT)) == false);
                doc.add(new Field("f_" + opts, value, ft));
            }
        }
    }

    static void addRandomStoredFields(Document doc, int numFields) {
        final int numValues = random().nextInt(3);
        for (int i = 0; i < numValues; ++i) {
            final String field = "sf-" + between(1, numFields);
            if (randomBoolean()) {
                doc.add(new StoredField(field, randomAlphaOfLength(5)));
            } else {
                doc.add(new StoredField(field, randomLong()));
            }
        }
    }

    static void addRandomIntLongPoints(Document doc) {
        final int numValues = random().nextInt(5);
        for (int i = 0; i < numValues; i++) {
            if (randomBoolean()) {
                doc.add(new IntPoint("int_point_" + randomIntBetween(1, 2), random().nextInt()));
            }
            if (randomBoolean()) {
                doc.add(new LongPoint("long_point_" + randomIntBetween(1, 2), random().nextLong()));
            }
        }
    }

    static FieldType randomTermVectorsFieldType() {
        FieldType fieldType = new FieldType(TextField.TYPE_NOT_STORED);
        fieldType.setStoreTermVectors(true);
        fieldType.setStoreTermVectorPositions(randomBoolean());
        fieldType.setStoreTermVectorOffsets(randomBoolean());
        // TODO: add payloads
        fieldType.setStoreTermVectorPayloads(false);
        return fieldType;
    }

    static void addRandomTermVectors(Document doc) {
        int numFields = randomFrom(1, 3);
        for (int f = 0; f < numFields; f++) {
            doc.add(new Field("vector-" + f, randomAlphaOfLength(5), randomTermVectorsFieldType()));
        }
    }

    static void addRandomKnnVectors(Document doc) {
        int numFields = randomFrom(1, 3);
        for (int f = 0; f < numFields; f++) {
            doc.add(new KnnFloatVectorField("knnvector-" + f, randomFloatVector(DEFAULT_VECTOR_DIMENSION)));
        }
    }

    static void addRandomBloomFilterField(Document doc) {
        doc.add(new BloomFilterField(randomAlphaOfLength(5)));
    }

    static void addRandomFields(Document doc) {
        if (randomBoolean()) {
            addRandomDocValuesField(doc, false);
        }
        if (randomBoolean()) {
            addRandomPostings(doc);
        }
        if (randomBoolean()) {
            addRandomIntLongPoints(doc);
        }
        if (randomBoolean()) {
            final int numValues = random().nextInt(5);
            for (int i = 0; i < numValues; i++) {
                addFieldsToDoc(
                    doc,
                    LatLonShape.createIndexableFields(
                        "triangle_" + randomIntBetween(1, 2),
                        GeoTestUtil.nextLatitude(),
                        GeoTestUtil.nextLongitude()
                    )
                );
            }
        }
        if (randomBoolean()) {
            addRandomStoredFields(doc, between(1, 3));
        }
        if (randomBoolean()) {
            addRandomTermVectors(doc);
        }
        if (randomBoolean()) {
            addRandomKnnVectors(doc);
        }

        if (randomBoolean()) {
            addRandomBloomFilterField(doc);
        }
    }

    static class FieldLookup {
        private final Map<String, FieldInfo> dvSuffixes = new HashMap<>();
        private final Map<String, FieldInfo> postingsSuffixes = new HashMap<>();
        private final Map<String, FieldInfo> vectorSuffixes = new HashMap<>();
        private final Map<String, FieldInfo> bloomFilterSuffixes = new HashMap<>();

        FieldLookup(FieldInfos fieldInfos) {
            for (FieldInfo field : fieldInfos) {
                Map<String, String> attributes = field.attributes();
                if (attributes != null) {
                    String postingsSuffix = attributes.get(PerFieldPostingsFormat.PER_FIELD_SUFFIX_KEY);
                    if (postingsSuffix != null) {
                        postingsSuffixes.put(postingsSuffix, field);
                    }
                    String dvSuffix = attributes.get(PerFieldDocValuesFormat.PER_FIELD_SUFFIX_KEY);
                    if (dvSuffix != null) {
                        // Bloom filters are defined as binary doc values, so we have to check whether or not
                        // the field is a bloom filter
                        String isBloomFilterAttribute = attributes.get(BloomFilterField.IS_BLOOM_FILTER_ATTRIBUTE);
                        if (isBloomFilterAttribute != null) {
                            bloomFilterSuffixes.put(dvSuffix, field);
                        } else {
                            dvSuffixes.put(dvSuffix, field);
                        }
                    }
                    String vectorSuffix = attributes.get(PerFieldKnnVectorsFormat.PER_FIELD_SUFFIX_KEY);
                    if (vectorSuffix != null) {
                        vectorSuffixes.put(vectorSuffix, field);
                    }
                }
            }
        }

        /**
         * Returns the codec suffix from this file name, or null if there is no suffix.
         */
        private static String parseSuffix(String filename) {
            if (filename.startsWith("_") == false) {
                return null;
            }
            String[] parts = IndexFileNames.stripExtension(filename).substring(1).split("_");
            // 4 cases:
            // segment.ext
            // segment_gen.ext
            // segment_codec_suffix.ext
            // segment_gen_codec_suffix.ext
            if (parts.length == 3) {
                return parts[2];
            } else if (parts.length == 4) {
                return parts[3];
            } else {
                return null;
            }
        }

        String getDocValuesField(String fileName) {
            final String suffix = parseSuffix(fileName);
            final FieldInfo field = dvSuffixes.get(suffix);
            assertThat("dvSuffix[" + dvSuffixes + "] fileName[" + fileName + "]", field, notNullValue());
            return field.name;
        }

        String getPostingsField(String fileName) {
            final String suffix = parseSuffix(fileName);
            final FieldInfo field = postingsSuffixes.get(suffix);
            assertThat("postingsSuffixes[" + postingsSuffixes + "] fileName[" + fileName + "]", field, notNullValue());
            return field.name;
        }

        String getVectorsField(String fileName) {
            final String suffix = parseSuffix(fileName);
            final FieldInfo field = vectorSuffixes.get(suffix);
            assertThat("vectorSuffixes[" + vectorSuffixes + "] fileName[" + fileName + "]", field, notNullValue());
            return field.name;
        }

        String getBloomFilterField(String fileName) {
            final String suffix = parseSuffix(fileName);
            final FieldInfo field = bloomFilterSuffixes.get(suffix);
            assertThat("bloomFilterSuffixes[" + bloomFilterSuffixes + "] fileName[" + fileName + "]", field, notNullValue());
            return field.name;
        }
    }

    static void rewriteIndexWithPerFieldCodec(Directory source, CodecMode mode, Directory dst) throws IOException {
        try (DirectoryReader reader = DirectoryReader.open(source)) {
            IndexWriterConfig config = new IndexWriterConfig().setSoftDeletesField(Lucene.SOFT_DELETES_FIELD)
                .setUseCompoundFile(randomBoolean())
                .setCodec(new Lucene104Codec(mode.mode()) {
                    @Override
                    public PostingsFormat getPostingsFormatForField(String field) {
                        return new ES812PostingsFormat();
                    }

                    @Override
                    public DocValuesFormat getDocValuesFormatForField(String field) {
                        if (field.equals(BloomFilterField.NAME)) {
                            return new ES94BloomFilterDocValuesFormat(BigArrays.NON_RECYCLING_INSTANCE, BloomFilterField.NAME);
                        }
                        return new Lucene90DocValuesFormat();
                    }

                    @Override
                    public KnnVectorsFormat getKnnVectorsFormatForField(String field) {
                        return new Lucene99HnswVectorsFormat();
                    }

                    @Override
                    public String toString() {
                        return super.toString();
                    }
                })
                .setOpenMode(IndexWriterConfig.OpenMode.CREATE);
            try (IndexWriter writer = new IndexWriter(dst, config)) {
                for (LeafReaderContext leaf : reader.leaves()) {
                    final SegmentReader segmentReader = Lucene.segmentReader(leaf.reader());
                    writer.addIndexes(segmentReader);
                }
                writer.commit();
            }
        }
    }

    static IndexDiskUsageStats collectPerFieldStats(Directory directory) throws IOException {
        try (DirectoryReader reader = DirectoryReader.open(directory)) {
            final IndexDiskUsageStats stats = new IndexDiskUsageStats(IndexDiskUsageAnalyzer.getIndexSize(lastCommit(directory)));
            for (LeafReaderContext leaf : reader.leaves()) {
                collectPerFieldStats(Lucene.segmentReader(leaf.reader()), stats);
            }
            return stats;
        }
    }

    static void collectPerFieldStats(SegmentReader reader, IndexDiskUsageStats stats) throws IOException {
        final SegmentInfo sis = reader.getSegmentInfo().info;
        final String[] files;
        final Directory directory;
        if (sis.getUseCompoundFile()) {
            directory = sis.getCodec().compoundFormat().getCompoundReader(reader.directory(), sis);
            files = directory.listAll();
        } else {
            directory = reader.directory();
            files = sis.files().toArray(new String[0]);
        }
        final FieldLookup fieldLookup = new FieldLookup(reader.getFieldInfos());
        try {
            for (String file : files) {
                final LuceneFilesExtensions ext = LuceneFilesExtensions.fromFile(file);
                if (ext == null) {
                    continue;
                }
                final long bytes = directory.fileLength(file);
                switch (ext) {
                    case DVD, DVM, DVS -> stats.addDocValues(fieldLookup.getDocValuesField(file), bytes);
                    case TIM, TIP, TMD, DOC, POS, PAY -> stats.addInvertedIndex(fieldLookup.getPostingsField(file), bytes);
                    case KDI, KDD, KDM, DIM -> stats.addPoints("_all_points_fields", bytes);
                    case FDT, FDX, FDM ->
                        // We don't have per field Codec for stored, vector, and norms field
                        stats.addStoredField("_all_stored_fields", bytes);
                    case TVX, TVD -> stats.addTermVectors("_all_vectors_fields", bytes);
                    case NVD, NVM -> stats.addNorms("_all_norms_fields", bytes);
                    case VEM, VEMF, VEC, VEX, VEQ, VEMQ -> stats.addKnnVectors(fieldLookup.getVectorsField(file), bytes);
                    case SFBF -> stats.addBloomFilter(fieldLookup.getBloomFilterField(file), bytes);
                }
            }
        } finally {
            if (directory != reader.directory()) {
                IOUtils.close(directory);
            }
        }
    }

    private static void assertStats(IndexDiskUsageStats actualStats, IndexDiskUsageStats perFieldStats) {
        final List<String> fields = actualStats.getFields().keySet().stream().sorted().toList();
        for (String field : fields) {
            IndexDiskUsageStats.PerFieldDiskUsage actualField = actualStats.getFields().get(field);
            IndexDiskUsageStats.PerFieldDiskUsage expectedField = perFieldStats.getFields().get(field);
            if (expectedField == null) {
                assertThat(actualField.getDocValuesBytes(), equalTo(0L));
                assertThat(actualField.getDocValuesSkipperBytes(), equalTo(0L));
                assertThat(actualField.getInvertedIndexBytes(), equalTo(0L));
                continue;
            }
            // Allow difference up to 2.5KB as we can load up to 256 long values in the table for numeric docValues
            assertFieldStats(
                field,
                "doc values and skippers",
                actualField.getDocValuesBytes() + actualField.getDocValuesSkipperBytes(),
                expectedField.getDocValuesBytes() + expectedField.getDocValuesSkipperBytes(),
                0.01,
                2560
            );
            assertFieldStats(
                field,
                "inverted index",
                actualField.getInvertedIndexBytes(),
                expectedField.getInvertedIndexBytes(),
                0.01,
                2048
            );
            // getOffHeapByteSize is payload-only. On-disk .vec also has codec header/footer and,
            // since lucene#16771, up to one 4KB page of alignment padding. One block is no longer
            // enough; allow two pages.
            assertFieldStats(field, "knn vectors", actualField.getKnnVectorsBytes(), expectedField.getKnnVectorsBytes(), 0.01, 8192);
        }
        // We are not able to collect per field stats for stored, vector, points, and norms
        IndexDiskUsageStats.PerFieldDiskUsage actualTotal = actualStats.total();
        IndexDiskUsageStats.PerFieldDiskUsage expectedTotal = perFieldStats.total();
        assertFieldStats("total", "stored fields", actualTotal.getStoredFieldBytes(), expectedTotal.getStoredFieldBytes(), 0.01, 2048);
        assertFieldStats("total", "points", actualTotal.getPointsBytes(), expectedTotal.getPointsBytes(), 0.01, 2048);
        assertFieldStats("total", "term vectors", actualTotal.getTermVectorsBytes(), expectedTotal.getTermVectorsBytes(), 0.01, 2048);
        assertFieldStats("total", "norms", actualTotal.getNormsBytes(), expectedTotal.getNormsBytes(), 0.01, 2048);
    }

    private static void assertFieldStats(
        String fieldName,
        String fieldType,
        long actualBytes,
        long expectedBytes,
        double allowErrorPercentage,
        long allowErrorBytes
    ) {
        long margin = allowErrorBytes;
        if (allowErrorPercentage * actualBytes > allowErrorBytes) {
            margin = (long) (allowErrorPercentage * actualBytes);
        }
        final boolean inRange = expectedBytes - margin <= actualBytes && actualBytes <= expectedBytes + margin;
        if (inRange == false) {
            throw new AssertionError("field=" + fieldName + " type=" + fieldType + " actual=" + actualBytes + " expected=" + expectedBytes);
        }
    }

    private static IndexCommit lastCommit(Directory directory) throws IOException {
        final List<IndexCommit> commits = DirectoryReader.listCommits(directory);
        assertThat(commits, not(empty()));
        return commits.get(commits.size() - 1);
    }

    private static ShardId testShardId() {
        return new ShardId("test_index", "_na_", randomIntBetween(0, 3));
    }

    private static class RandomMatchQuery extends Query {
        @Override
        public Weight createWeight(IndexSearcher searcher, ScoreMode scoreMode, float boost) throws IOException {
            return new ConstantScoreWeight(this, 1.0f) {
                @Override
                public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
                    final FixedBitSet bits = new FixedBitSet(context.reader().maxDoc());
                    for (int i = 0; i < bits.length(); i++) {
                        if (randomBoolean()) {
                            bits.set(i);
                        }
                    }
                    Scorer scorer = new ConstantScoreScorer(1.0f, ScoreMode.COMPLETE_NO_SCORES, new BitSetIterator(bits, bits.length()));
                    return new DefaultScorerSupplier(scorer);
                }

                @Override
                public boolean isCacheable(LeafReaderContext ctx) {
                    return false;
                }
            };
        }

        @Override
        public String toString(String field) {
            return "RandomMatchQuery";
        }

        @Override
        public void visit(QueryVisitor visitor) {

        }

        @Override
        public boolean equals(Object obj) {
            return this == obj;
        }

        @Override
        public int hashCode() {
            return System.identityHashCode(this);
        }
    }

    /**
     * Asserts that we properly handle situations where segments have FieldInfos, but associated documents are gone
     */
    private static void analyzeDiskUsageAfterDeleteRandomDocuments(Directory dir) throws IOException {
        int iterations = between(5, 20);
        for (int i = 0; i < iterations; i++) {
            IndexWriterConfig config = new IndexWriterConfig().setCommitOnClose(true);
            final IndexWriter.DocStats docStats;
            try (IndexWriter writer = new IndexWriter(dir, config); DirectoryReader reader = DirectoryReader.open(writer)) {
                writer.deleteDocuments(new RandomMatchQuery());
                writer.flush();
                writer.commit();
                docStats = writer.getDocStats();
            }
            IndexDiskUsageStats stats = IndexDiskUsageAnalyzer.analyze(testShardId(), lastCommit(dir), () -> {});
            if (docStats.numDocs == 0) {
                return;
            }
            assertThat(stats.total().getPointsBytes(), greaterThanOrEqualTo(0L));
        }
    }

    static class BloomFilterField extends Field {
        static final String NAME = "bloom_filter";
        static final String IS_BLOOM_FILTER_ATTRIBUTE = "is_bloom_filter_attribute";
        private static final FieldType TYPE;

        static {
            TYPE = new FieldType();
            TYPE.setIndexOptions(IndexOptions.NONE);
            TYPE.setDocValuesType(DocValuesType.BINARY);
            TYPE.setStored(false);
            TYPE.putAttribute(IS_BLOOM_FILTER_ATTRIBUTE, "true");
            TYPE.freeze();
        }

        private final BytesRef binaryValue;

        BloomFilterField(String value) {
            super(NAME, TYPE);
            this.binaryValue = new BytesRef(value);
        }

        @Override
        public BytesRef binaryValue() {
            return binaryValue;
        }
    }

    static final int SMALL_SKIP_INTERVAL = 4;

    // a tiny interval gives many skip index leaves, and several levels, from a few hundred documents
    static class CodecWithSmallSkipInterval extends Lucene104Codec {
        private final DocValuesFormat smallIntervalFormat = new Lucene90DocValuesFormat(SMALL_SKIP_INTERVAL);

        CodecWithSmallSkipInterval(Mode mode) {
            super(mode);
        }

        @Override
        public DocValuesFormat getDocValuesFormatForField(String field) {
            return smallIntervalFormat;
        }
    }

    static class CodecWithBloomFilter extends Lucene104Codec {
        private final ES94BloomFilterDocValuesFormat bloomFilterDocValuesFormat;

        CodecWithBloomFilter(Mode mode, int bloomFilterSize) {
            super(mode);
            this.bloomFilterDocValuesFormat = new ES94BloomFilterDocValuesFormat(BigArrays.NON_RECYCLING_INSTANCE, BloomFilterField.NAME) {
                @Override
                public int bloomFilterSizeInBytesForNewSegment(int numDocs) {
                    return bloomFilterSize;
                }
            };
        }

        @Override
        public DocValuesFormat getDocValuesFormatForField(String field) {
            if (field.equals(BloomFilterField.NAME)) {
                return bloomFilterDocValuesFormat;
            }
            return super.getDocValuesFormatForField(field);
        }
    }
}
