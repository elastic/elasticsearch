/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.estimator;

import org.apache.lucene.backward_codecs.lucene90.blocktree.FieldReader;
import org.apache.lucene.codecs.Codec;
import org.apache.lucene.codecs.DocValuesProducer;
import org.apache.lucene.codecs.PostingsFormat;
import org.apache.lucene.codecs.lucene104.Lucene104Codec;
import org.apache.lucene.codecs.lucene104.Lucene104PostingsFormat;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field.Store;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.document.TextField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.IndexOptions;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.IndexableField;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.Terms;
import org.apache.lucene.internal.hppc.IntObjectHashMap;
import org.apache.lucene.search.suggest.document.Completion101PostingsFormat;
import org.apache.lucene.search.suggest.document.Completion104PostingsFormat;
import org.apache.lucene.search.suggest.document.CompletionTerms;
import org.apache.lucene.search.suggest.document.NRTSuggester;
import org.apache.lucene.search.suggest.document.SuggestField;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.FilterIndexInput;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.tests.store.BaseDirectoryWrapper;
import org.apache.lucene.tests.util.RamUsageTester;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.apache.lucene.util.fst.ByteSequenceOutputs;
import org.apache.lucene.util.fst.FST;
import org.apache.lucene.util.fst.OffHeapFSTStore;
import org.apache.lucene.util.fst.PairOutputs;
import org.apache.lucene.util.fst.PositiveIntOutputs;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.index.MapperTestUtils;
import org.elasticsearch.index.codec.PerFieldFormatSupplier;
import org.elasticsearch.index.codec.TrackingPostingsInMemoryBytesCodec;
import org.elasticsearch.index.codec.bloomfilter.ES87BloomFilterPostingsFormat;
import org.elasticsearch.index.codec.estimator.PostingsReaderHeapEstimator.ReaderFamily;
import org.elasticsearch.index.codec.estimator.PostingsReaderHeapEstimator.TermsUse;
import org.elasticsearch.index.codec.postings.ES812PostingsFormat;
import org.elasticsearch.index.codec.postings.Lucene90BlockTreeTermsWriter;
import org.elasticsearch.index.codec.tsdb.TSDBSyntheticIdPostingsFormat;
import org.elasticsearch.index.codec.tsdb.TSDBSyntheticIdPostingsFormatTests;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

import static org.apache.lucene.codecs.perfield.PerFieldPostingsFormat.PER_FIELD_FORMAT_KEY;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;

public class PostingsReaderHeapEstimatorTests extends ESTestCase {

    private static final String SYNTHETIC_ID_FORMAT = new TSDBSyntheticIdPostingsFormat().getName();
    private static final String BLOOM_FILTER_FORMAT = new ES87BloomFilterPostingsFormat().getName();
    private static final String COMPLETION_FORMAT = new Completion104PostingsFormat().getName();
    private static final String ES812_FORMAT = new ES812PostingsFormat().getName();
    // NOTE: the bloom filter formats do not record their delegate, so the estimate charges them an FST block tree.
    private static final Set<String> FORMATS_CHARGED_A_ROOT_CODE = Set.of(ES812_FORMAT, BLOOM_FILTER_FORMAT);

    private static final int NUM_FIELDS = 200;
    private static final int FIELDS_BEFORE_MAP_RESIZE = 191;
    private static final int FIELDS_AFTER_MAP_RESIZE = 193;
    private static final long SMALLEST_OBJECT_BYTES = RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_OBJECT_HEADER);
    private static final long PER_SEGMENT_SLACK_BYTES_PER_FORMAT = 1024;

    private static final long REFERENCE_BYTES = RamUsageEstimator.NUM_BYTES_OBJECT_REF;
    private static final long ARRAY_HEADER_BYTES = RamUsageEstimator.NUM_BYTES_ARRAY_HEADER;
    private static final long HASH_MAP_TREE_NODE_BYTES = shallowSizeOf("java.util.HashMap$TreeNode");
    private static final long TREE_MAP_ENTRY_BYTES = shallowSizeOf("java.util.TreeMap$Entry");
    private static final long BYTES_REF_BYTES = RamUsageEstimator.shallowSizeOfInstance(BytesRef.class);
    private static final long FST_OBJECT_BYTES = RamUsageEstimator.shallowSizeOfInstance(FST.class) + RamUsageEstimator
        .shallowSizeOfInstance(FST.FSTMetadata.class) + RamUsageEstimator.shallowSizeOfInstance(OffHeapFSTStore.class);
    private static final long LOADED_SUGGESTER_BYTES = RamUsageEstimator.shallowSizeOfInstance(NRTSuggester.class) + FST_OBJECT_BYTES
        + RamUsageEstimator.shallowSizeOfInstance(PairOutputs.class) + RamUsageEstimator.shallowSizeOfInstance(PairOutputs.Pair.class);

    // NOTE: the rounding the estimate applies on purpose, restated here so that a changed production constant moves only the
    // estimate: three hash slots per entry, half an alignment of padding per array, and the root code encoding of the Lucene
    // 9.0 block tree at its largest.
    private static final long ASSUMED_HASH_SLOTS_PER_ENTRY = 3;
    private static final long ASSUMED_ARRAY_PADDING_BYTES = RamUsageEstimator.NUM_BYTES_OBJECT_ALIGNMENT / 2;
    private static final long ROOT_POINTER_VLONG_BYTES = 9;
    private static final long FLOOR_COUNT_VINT_BYTES = 2;
    private static final long FLOOR_BLOCK_LABEL_AND_VLONG_BYTES = 1 + 5;
    private static final long LEADING_BYTES_AFTER_THE_FIRST_BLOCK = 256;

    public void testBlockTreeFormat() throws IOException {
        for (int numFields : fieldCounts()) {
            assertEstimateMatchesRetainedHeap(measure(new Lucene104PostingsFormat(), numFields, 2));
        }
    }

    public void testES812Format() throws IOException {
        for (int numFields : fieldCounts()) {
            assertEstimateMatchesRetainedHeap(measure(new ES812PostingsFormat(), numFields, 2));
        }
    }

    public void testBloomFilterOverES812Format() throws IOException {
        for (int numFields : fieldCounts()) {
            assertEstimateMatchesRetainedHeap(measure(bloomFilterOver(new ES812PostingsFormat()), numFields, 2));
        }
    }

    public void testCompletionFormat() throws IOException {
        for (int numFields : fieldCounts()) {
            Measurement measurement = measure(new Completion104PostingsFormat(), numFields, 2);
            assertThat(measurement.loadedSuggesters(), equalTo(0));
            assertEstimateMatchesRetainedHeap(measurement);
        }
    }

    public void testCollidingFieldNamesTreeifyTheReaderMap() throws IOException {
        // NOTE: a HashMap treeifies a bucket only once its table has 64 slots, which takes eleven colliding entries.
        List<String> names = collidingFieldNames(NUM_FIELDS);
        assertThat(names.stream().map(String::hashCode).distinct().count(), equalTo(1L));
        List<Document> documents = new ArrayList<>(2);
        for (int doc = 0; doc < 2; doc++) {
            documents.add(suggestFieldsDocument(names, "_" + doc));
        }
        Measurement measurement = measure(new Completion104PostingsFormat(), documents);
        assertThat(measurement.treeNodes(), equalTo(NUM_FIELDS));
        assertEstimateMatchesRetainedHeap(measurement);
    }

    public void testCompletionFormatWithLoadedSuggesters() throws IOException {
        for (int numFields : fieldCounts()) {
            List<Measurement> measurements = new ArrayList<>(1);
            Completion104PostingsFormat format = new Completion104PostingsFormat();
            withSingleSegment(routingEveryFieldTo(format), documents(format, numFields, 2), segmentReader -> {
                for (FieldInfo fieldInfo : segmentReader.getFieldInfos()) {
                    if (segmentReader.terms(fieldInfo.name) instanceof CompletionTerms completionTerms) {
                        completionTerms.suggester();
                    }
                }
                measurements.add(measure(format.getName(), segmentReader));
            });
            Measurement measurement = measurements.get(0);
            assertThat(measurement.loadedSuggesters(), equalTo(measurement.fieldsWithTerms()));
            assertEstimateMatchesRetainedHeap(measurement);
        }
    }

    public void testES812RootSplitByHexTerms() throws IOException {
        List<Document> documents = new ArrayList<>(256);
        for (int doc = 0; doc < 256; doc++) {
            documents.add(sameTermInEveryField(Strings.format("%02x", doc)));
        }
        assertRootCodeGrewWithFloorBlocks(measure(new ES812PostingsFormat(), documents));
    }

    public void testES812RootSplitByTwoByteTerms() throws IOException {
        List<Document> documents = new ArrayList<>();
        for (char first = '!'; first <= '~'; first++) {
            for (char second = 'A'; second < 'A' + Lucene90BlockTreeTermsWriter.DEFAULT_MIN_BLOCK_SIZE - 1; second++) {
                documents.add(sameTermInEveryField(String.valueOf(new char[] { first, second })));
            }
        }
        assertRootCodeGrewWithFloorBlocks(measure(new ES812PostingsFormat(), documents));
    }

    public void testES812RootCodeBoundAroundTheRootBlockSize() throws IOException {
        int maxBlockSize = Lucene90BlockTreeTermsWriter.DEFAULT_MAX_BLOCK_SIZE;
        for (int numTerms : List.of(maxBlockSize, maxBlockSize + 1)) {
            int leadingBytes = randomIntBetween(1, 8);
            boolean emptyTerm = randomBoolean();
            List<Document> documents = new ArrayList<>(numTerms);
            for (int term = 0; term < numTerms; term++) {
                String value = emptyTerm && term == 0 ? "" : Strings.format("%c%02d", 'a' + term % leadingBytes, term);
                documents.add(sameTermInEveryField(value));
            }
            Measurement measurement = measure(new ES812PostingsFormat(), documents);
            assertThat(measurement.rootCodeFields(), equalTo(NUM_FIELDS));
            assertEstimateMatchesRetainedHeap(measurement);
        }
    }

    public void testRandomTermShapes() throws IOException {
        PostingsFormat format = randomFrom(
            new Lucene104PostingsFormat(),
            new ES812PostingsFormat(),
            bloomFilterOver(new ES812PostingsFormat()),
            new Completion104PostingsFormat()
        );
        int numDocs = randomIntBetween(1, 300);
        int minTermLength = format instanceof Completion104PostingsFormat ? 1 : 0;
        int maxTermLength = randomIntBetween(minTermLength, 3);
        List<Document> documents = new ArrayList<>(numDocs);
        for (int doc = 0; doc < numDocs; doc++) {
            Document document = new Document();
            for (int field = 0; field < NUM_FIELDS; field++) {
                document.add(indexedField(format, "field_" + field, randomAlphaOfLengthBetween(minTermLength, maxTermLength)));
            }
            documents.add(document);
        }
        assertEstimateMatchesRetainedHeap(measure(format, documents));
    }

    public void testSingleTermFieldsAreChargedTwoHolders() throws IOException {
        Measurement measurement = measure(randomFrom(new Lucene104PostingsFormat(), new ES812PostingsFormat()), NUM_FIELDS, 1);
        assertThat(measurement.singleTermFields(), equalTo(NUM_FIELDS));
        assertEstimateMatchesRetainedHeap(measurement);
    }

    public void testBloomFilterOverBlockTreeFormatIsAnUpperBound() throws IOException {
        Measurement measurement = measure(bloomFilterOver(new Lucene104PostingsFormat()), NUM_FIELDS, 2);
        assertThat(measurement.rootCodeFields(), equalTo(0));
        long perSegmentBytes = measurement.perSegmentBytes();
        assertThat(
            mismatch(measurement, "the bloom filter family overshoots a block tree delegate by more than the FST objects"),
            -perSegmentBytes,
            lessThanOrEqualTo(FST_OBJECT_BYTES * measurement.fieldsWithTerms())
        );
        assertThat(
            mismatch(measurement, "the bloom filter family must not undercount a block tree delegate"),
            perSegmentBytes,
            lessThanOrEqualTo(PER_SEGMENT_SLACK_BYTES_PER_FORMAT)
        );
    }

    public void testSyntheticIdIndex() throws IOException {
        BaseDirectoryWrapper directory = newDirectory();
        directory.setCheckIndexOnClose(false);
        TSDBSyntheticIdPostingsFormatTests.runTestWithRandomDocs(directory, (writer, docs) -> {
            writer.commit();
            try (DirectoryReader reader = DirectoryReader.open(writer)) {
                for (LeafReaderContext leaf : reader.leaves()) {
                    SegmentReader segmentReader = Lucene.segmentReader(leaf.reader());
                    assertThat(
                        segmentReader.getFieldInfos().fieldInfo(IdFieldMapper.NAME).getAttribute(PER_FIELD_FORMAT_KEY),
                        equalTo(SYNTHETIC_ID_FORMAT)
                    );
                    Measurement measurement = measure("time series index", segmentReader);
                    assertThat(
                        mismatch(measurement, "the synthetic _id family undercounts"),
                        measurement.perSegmentBytes(),
                        greaterThanOrEqualTo(0L)
                    );
                    assertThat(
                        mismatch(measurement, "the synthetic _id family overcounts"),
                        measurement.perSegmentBytes(),
                        lessThanOrEqualTo(PER_SEGMENT_SLACK_BYTES_PER_FORMAT * measurement.formats())
                    );
                }
            }
        });
    }

    public void testSyntheticIdIsCountedWithoutOpeningItsTerms() throws IOException {
        BaseDirectoryWrapper innerDirectory = newDirectory();
        innerDirectory.setCheckIndexOnClose(false);
        AtomicInteger reads = new AtomicInteger();
        AtomicInteger prefetches = new AtomicInteger();
        Directory directory = countingAccesses(innerDirectory, reads, prefetches);
        TSDBSyntheticIdPostingsFormatTests.runTestWithRandomDocs(directory, (writer, docs) -> {
            writer.commit();
            try (DirectoryReader reader = DirectoryReader.open(writer)) {
                for (LeafReaderContext leaf : reader.leaves()) {
                    SegmentReader segmentReader = Lucene.segmentReader(leaf.reader());
                    reads.set(0);
                    prefetches.set(0);
                    long estimate = PostingsReaderHeapEstimator.estimateFieldOverheadBytes(segmentReader);
                    assertThat(estimate, greaterThanOrEqualTo(PostingsReaderHeapEstimator.familyFor(SYNTHETIC_ID_FORMAT).fixedBytes));
                    assertThat("estimating must not prefetch anything", prefetches.get(), equalTo(0));
                    assertThat("estimating must not read the index", reads.get(), equalTo(0));
                    segmentReader.terms(IdFieldMapper.NAME);
                    assertThat("opening the synthetic _id terms is what prefetches its bloom filter", prefetches.get(), greaterThan(0));
                }
            }
        });
    }

    public void testEstimatingDoesNotReadTheIndex() throws IOException {
        List<PostingsFormat> formats = List.of(
            new Lucene104PostingsFormat(),
            new ES812PostingsFormat(),
            bloomFilterOver(new ES812PostingsFormat()),
            new Completion104PostingsFormat()
        );
        for (PostingsFormat format : formats) {
            AtomicInteger reads = new AtomicInteger();
            AtomicInteger prefetches = new AtomicInteger();
            try (Directory directory = countingAccesses(newDirectory(), reads, prefetches)) {
                withSingleSegment(directory, routingEveryFieldTo(format), documentsAboveTheRootBlockSize(format), segmentReader -> {
                    assertThat(
                        segmentReader.terms("field_0").size(),
                        greaterThan((long) Lucene90BlockTreeTermsWriter.DEFAULT_MAX_BLOCK_SIZE)
                    );
                    reads.set(0);
                    prefetches.set(0);
                    assertThat(PostingsReaderHeapEstimator.estimateBytes(segmentReader), greaterThan(0L));
                    assertThat("estimating [" + format.getName() + "] must not read the index", reads.get(), equalTo(0));
                    assertThat("estimating [" + format.getName() + "] must not prefetch anything", prefetches.get(), equalTo(0));
                });
            }
        }
    }

    public void testFormatWithoutAnEntryIsChargedWithoutOpeningItsTerms() throws IOException {
        // NOTE: the Lucene 10.1 completion format wraps a read-only postings format, so the fixture gives it one that can write.
        PostingsFormat format = new Completion101PostingsFormat() {
            @Override
            protected PostingsFormat delegatePostingsFormat() {
                return new Lucene104PostingsFormat();
            }
        };
        assertThat(PostingsReaderHeapEstimator.FAMILY_BY_FORMAT, not(hasKey(format.getName())));
        AtomicInteger reads = new AtomicInteger();
        AtomicInteger prefetches = new AtomicInteger();
        try (Directory directory = countingAccesses(newDirectory(), reads, prefetches)) {
            withSingleSegment(directory, routingEveryFieldTo(format), documentsAboveTheRootBlockSize(format), segmentReader -> {
                int fields = segmentReader.getFieldInfos().size();
                long retained = RamUsageTester.ramUsed(segmentReader.getPostingsReader(), new PostingsReaderAccumulator(new ByteArrays()));
                reads.set(0);
                prefetches.set(0);
                long estimate = PostingsReaderHeapEstimator.estimateFieldOverheadBytes(segmentReader);
                assertThat("estimating must not read the index", reads.get(), equalTo(0));
                assertThat("estimating must not prefetch anything", prefetches.get(), equalTo(0));
                assertThat(estimate, equalTo(fields * ReaderFamily.UNKNOWN.fixedBytes));
                assertThat("the fallback must cover the readers of a format without an entry", estimate, greaterThanOrEqualTo(retained));
                segmentReader.terms("field_0").getMax();
                assertThat("the terms of this format read the index to find their max term", reads.get(), greaterThan(0));
            });
        }
    }

    public void testFieldsMergedAwayAreChargedTheirRoutingEntry() throws IOException {
        PostingsFormat format = randomFrom(new Lucene104PostingsFormat(), new ES812PostingsFormat());
        try (Directory directory = newDirectory()) {
            try (IndexWriter writer = new IndexWriter(directory, routingEveryFieldTo(format))) {
                Document deleted = sameTermInEveryField("value");
                deleted.add(new StringField("id", "deleted", Store.NO));
                writer.addDocument(deleted);
                Document kept = new Document();
                kept.add(new StringField("id", "kept", Store.NO));
                writer.addDocument(kept);
                writer.commit();
                writer.deleteDocuments(new Term("id", "deleted"));
                writer.forceMerge(1);
                writer.commit();
            }
            try (DirectoryReader reader = DirectoryReader.open(directory)) {
                assertThat(reader.leaves().size(), equalTo(1));
                SegmentReader segmentReader = (SegmentReader) reader.leaves().get(0).reader();
                for (int field = 0; field < NUM_FIELDS; field++) {
                    String name = "field_" + field;
                    assertThat(segmentReader.getFieldInfos().fieldInfo(name).getAttribute(PER_FIELD_FORMAT_KEY), equalTo(format.getName()));
                    assertNull(segmentReader.terms(name));
                }
                long routingBytes = NUM_FIELDS * TREE_MAP_ENTRY_BYTES;
                assertThat(
                    "the fixture cannot detect the missing routing entries",
                    routingBytes,
                    greaterThan(PER_SEGMENT_SLACK_BYTES_PER_FORMAT)
                );
                long retained = RamUsageTester.ramUsed(segmentReader.getPostingsReader(), new PostingsReaderAccumulator(new ByteArrays()));
                long estimate = PostingsReaderHeapEstimator.estimateFieldOverheadBytes(segmentReader);
                assertThat(
                    "the routing entries of the fields that merged away are retained but not covered by the estimate",
                    retained - estimate,
                    lessThanOrEqualTo(PER_SEGMENT_SLACK_BYTES_PER_FORMAT)
                );
                assertThat("the estimate charges a reader to fields that merged away", estimate, lessThanOrEqualTo(retained));
            }
        }
    }

    public void testFieldsThatNeverHadTermsContributeNothing() throws IOException {
        PostingsFormat format = new Lucene104PostingsFormat();
        Document document = new Document();
        document.add(new TextField("empty", "", Store.NO));
        document.add(new StringField("real", "value", Store.NO));
        withSingleSegment(routingEveryFieldTo(format), List.of(document), segmentReader -> {
            assertThat(segmentReader.getFieldInfos().fieldInfo("empty").getIndexOptions(), not(IndexOptions.NONE));
            assertNull(segmentReader.getFieldInfos().fieldInfo("empty").getAttribute(PER_FIELD_FORMAT_KEY));
            assertNull(segmentReader.terms("empty"));
            long estimate = PostingsReaderHeapEstimator.estimateFieldOverheadBytes(segmentReader);
            assertThat(estimate, equalTo(PostingsReaderHeapEstimator.familyFor(format.getName()).fixedBytes));
        });
    }

    public void testTrackedTermBytesAreAddedToTheOverhead() throws IOException {
        boolean tracking = randomBoolean();
        IndexWriterConfig config = new IndexWriterConfig();
        if (tracking) {
            config.setCodec(new TrackingPostingsInMemoryBytesCodec(config.getCodec()));
        }
        withSingleSegment(config, List.of(stringFieldsDocument(randomIntBetween(1, 20), "")), segmentReader -> {
            SegmentInfo segmentInfo = segmentReader.getSegmentInfo().info;
            String trackedBytes = segmentInfo.getAttribute(TrackingPostingsInMemoryBytesCodec.IN_MEMORY_POSTINGS_BYTES_KEY);
            long expectedTermBytes = tracking ? Long.parseLong(trackedBytes) : 0;
            if (tracking) {
                assertThat(expectedTermBytes, greaterThan(0L));
            } else {
                assertNull(trackedBytes);
            }
            assertThat(
                PostingsReaderHeapEstimator.estimateBytes(segmentReader),
                equalTo(expectedTermBytes + PostingsReaderHeapEstimator.estimateFieldOverheadBytes(segmentReader))
            );
        });
    }

    public void testFieldsWithoutPostingsContributeNothing() throws IOException {
        Document document = new Document();
        for (int i = 0; i < randomIntBetween(1, 20); i++) {
            document.add(new NumericDocValuesField("field_" + i, i));
        }
        withSingleSegment(new IndexWriterConfig(), List.of(document), segmentReader -> {
            assertThat(segmentReader.getFieldInfos().size(), greaterThan(0));
            assertThat(PostingsReaderHeapEstimator.estimateFieldOverheadBytes(segmentReader), equalTo(0L));
        });
    }

    public void testHandComposedSizesMatchTheClassLayouts() {
        assertComposedSizeMatches(
            "TREE_MAP_ENTRY_BYTES",
            PostingsReaderHeapEstimator.ObjectLayout.TREE_MAP_ENTRY_BYTES,
            "java.util.TreeMap$Entry"
        );
        long tableShare = ASSUMED_HASH_SLOTS_PER_ENTRY * REFERENCE_BYTES;
        assertComposedSizeMatches(
            "HASH_MAP_ENTRY_BYTES",
            PostingsReaderHeapEstimator.ObjectLayout.HASH_MAP_ENTRY_BYTES - tableShare,
            "java.util.HashMap$TreeNode"
        );
        assertComposedSizeMatches(
            "BLOOM_FILTER_RECORD_BYTES",
            PostingsReaderHeapEstimator.ObjectLayout.BLOOM_FILTER_RECORD_BYTES,
            "org.elasticsearch.index.codec.bloomfilter.ES87BloomFilterPostingsFormat$BloomFilter"
        );
    }

    public void testFormatWithoutAnEntryUsesTheLargestEstimate() {
        long largestRootCodeBytes = ROOT_POINTER_VLONG_BYTES + FLOOR_COUNT_VINT_BYTES + LEADING_BYTES_AFTER_THE_FIRST_BLOCK
            * FLOOR_BLOCK_LABEL_AND_VLONG_BYTES;
        for (ReaderFamily family : ReaderFamily.values()) {
            long largestFieldBytes = family.termsUse == TermsUse.ROOT_CODE ? family.fixedBytes + largestRootCodeBytes : family.fixedBytes;
            assertThat(family.name(), ReaderFamily.UNKNOWN.fixedBytes, greaterThanOrEqualTo(largestFieldBytes));
        }
        assertThat(ReaderFamily.UNKNOWN.termsUse, equalTo(TermsUse.NOT_OPENED));
        assertThat(PostingsReaderHeapEstimator.familyFor(randomAlphaOfLength(10)), equalTo(ReaderFamily.UNKNOWN));
    }

    public void testEveryPostingsFormatElasticsearchWritesHasAnEntry() throws IOException {
        for (String name : postingsFormatsElasticsearchWrites()) {
            assertThat(
                "postings format [" + name + "] needs an entry in PostingsReaderHeapEstimator",
                PostingsReaderHeapEstimator.FAMILY_BY_FORMAT,
                hasKey(name)
            );
        }
    }

    private static List<Integer> fieldCounts() {
        return List.of(NUM_FIELDS, FIELDS_BEFORE_MAP_RESIZE, FIELDS_AFTER_MAP_RESIZE, randomIntBetween(100, 300));
    }

    private static void assertComposedSizeMatches(String constant, long composedBytes, String className) {
        long shallowBytes = shallowSizeOf(className);
        assertThat(
            Strings.format(
                "PostingsReaderHeapEstimator.ObjectLayout.%s composes [%d] bytes but an instance of [%s] now takes [%d] bytes; "
                    + "a field was probably added to or removed from that class, update the composition to match",
                constant,
                composedBytes,
                className,
                shallowBytes
            ),
            composedBytes,
            equalTo(shallowBytes)
        );
    }

    private static long shallowSizeOf(String className) {
        try {
            return RamUsageEstimator.shallowSizeOfInstance(Class.forName(className));
        } catch (ClassNotFoundException e) {
            throw new AssertionError(e);
        }
    }

    private static void assertRootCodeGrewWithFloorBlocks(Measurement measurement) {
        assertThat(measurement.rootCodeFields(), equalTo(NUM_FIELDS));
        assertThat(
            "the fixture should split every root block into floor blocks",
            measurement.largestByteArrayBytes(),
            greaterThan(arrayBytes(ROOT_POINTER_VLONG_BYTES))
        );
        assertEstimateMatchesRetainedHeap(measurement);
    }

    /**
     * The retained heap is compared raw, so an undercount of any kind shows up as the readers retaining more than the estimate
     * plus the per-segment allowance. On top of that the structure is compared exactly: the only permitted differences are the
     * rounding the estimate applies on purpose, restated in this class, and the per-segment objects it omits, which must stay
     * non negative and within the allowance per format. A fixture is only meaningful when one object per field outweighs that
     * allowance, which is asserted too.
     */
    private static void assertEstimateMatchesRetainedHeap(Measurement measurement) {
        long perSegmentSlack = PER_SEGMENT_SLACK_BYTES_PER_FORMAT * measurement.formats();
        assertThat(
            "the fixture cannot detect one missing object per field",
            SMALLEST_OBJECT_BYTES * measurement.fieldsWithTerms(),
            greaterThan(perSegmentSlack)
        );
        assertThat(
            mismatch(measurement, "the readers retain more heap than the estimate covers"),
            measurement.retained() - measurement.estimate(),
            lessThanOrEqualTo(perSegmentSlack)
        );
        long perSegmentBytes = measurement.perSegmentBytes();
        assertThat(
            mismatch(measurement, "the estimate claims more per field than the readers retain; a retained object was probably removed"),
            perSegmentBytes,
            greaterThanOrEqualTo(0L)
        );
        assertThat(
            mismatch(
                measurement,
                "the readers retain more than the estimate and the per-segment allowance cover; a retained object was probably added"
            ),
            perSegmentBytes,
            lessThanOrEqualTo(perSegmentSlack)
        );
    }

    private static String mismatch(Measurement measurement, String reason) {
        return Strings.format(
            "%s. For [%s] over [%d] fields with terms the estimate is [%d] bytes ([%d] per field), the retained heap is [%d] bytes "
                + "([%d] per field) and the rounding the estimate applies on purpose amounts to [%d] bytes; compare the reader "
                + "classes with the ReaderFamily composition in PostingsReaderHeapEstimator",
            reason,
            measurement.label(),
            measurement.fieldsWithTerms(),
            measurement.estimate(),
            measurement.estimate() / measurement.fieldsWithTerms(),
            measurement.retained(),
            measurement.retained() / measurement.fieldsWithTerms(),
            measurement.deliberateRoundingBytes()
        );
    }

    /**
     * @param estimate the reader overhead estimate plus the term bytes that the tracking codec records for the segment
     * @param retained the measured retained heap of the postings reader, excluding what the segment reader owns
     * @param deliberateRoundingBytes what the estimate adds on top of the retained heap by rounding map slots, array padding
     *                                and the root code up to their assumed sizes, by the second term holder it charges a
     *                                single term field, by the suggester it charges a completion field that has not loaded
     *                                one, and by the tree node size it charges a plain hash map node
     */
    private record Measurement(
        String label,
        int fieldsWithTerms,
        int formats,
        int rootCodeFields,
        int singleTermFields,
        int loadedSuggesters,
        int treeNodes,
        long largestByteArrayBytes,
        long estimate,
        long retained,
        long deliberateRoundingBytes
    ) {
        long perSegmentBytes() {
            return retained + deliberateRoundingBytes - estimate;
        }
    }

    private static Measurement measure(PostingsFormat format, int numFields, int numDocs) throws IOException {
        return measure(format, documents(format, numFields, numDocs));
    }

    private static List<Document> documents(PostingsFormat format, int numFields, int numDocs) {
        List<Document> documents = new ArrayList<>(numDocs);
        for (int doc = 0; doc < numDocs; doc++) {
            Document document = format instanceof Completion104PostingsFormat
                ? suggestFieldsDocument(numFields, "_" + doc)
                : stringFieldsDocument(numFields, "_" + doc);
            document.add(new NumericDocValuesField("doc_values_only", doc));
            documents.add(document);
        }
        return documents;
    }

    private static Measurement measure(PostingsFormat format, List<Document> documents) throws IOException {
        List<Measurement> measurements = new ArrayList<>(1);
        withSingleSegment(
            routingEveryFieldTo(format),
            documents,
            segmentReader -> measurements.add(measure(format.getName(), segmentReader))
        );
        return measurements.get(0);
    }

    private static Measurement measure(String label, SegmentReader segmentReader) throws IOException {
        ByteArrays byteArrays = new ByteArrays();
        PostingsReaderAccumulator accumulator = new PostingsReaderAccumulator(byteArrays);
        long retained = RamUsageTester.ramUsed(segmentReader.getPostingsReader(), accumulator);
        for (RootCode rootCode : accumulator.rootCodes) {
            assertThat(
                "the root code bound must cover the root code that the field reader retains",
                PostingsReaderHeapEstimator.ObjectLayout.fstRootCodeBytes(rootCode.terms()),
                greaterThanOrEqualTo((long) rootCode.length())
            );
        }
        Set<String> formats = new HashSet<>();
        Map<String, Integer> fieldsPerBlockTreeFormat = new HashMap<>();
        int bloomFilterFields = 0;
        int completionFields = 0;
        int fieldsWithTerms = 0;
        int singleTermFields = 0;
        long termArrayBytes = 0;
        long termBytes = 0;
        long rounding = 0;
        boolean sharedEmptyTermArray = false;
        for (FieldInfo fieldInfo : segmentReader.getFieldInfos()) {
            Terms terms = segmentReader.terms(fieldInfo.name);
            if (terms == null) {
                continue;
            }
            fieldsWithTerms++;
            String format = fieldInfo.getAttribute(PER_FIELD_FORMAT_KEY);
            formats.add(format);
            if (SYNTHETIC_ID_FORMAT.equals(format)) {
                continue;
            }
            if (BLOOM_FILTER_FORMAT.equals(format)) {
                bloomFilterFields++;
            } else if (COMPLETION_FORMAT.equals(format)) {
                completionFields++;
            }
            fieldsPerBlockTreeFormat.merge(format, 1, Integer::sum);
            BytesRef min = terms.getMin();
            BytesRef max = terms.getMax();
            List<BytesRef> retainedTerms = terms.size() == 1 ? List.of(min) : List.of(min, max);
            for (BytesRef term : retainedTerms) {
                termBytes += term.length;
                // NOTE: an empty term points at the BytesRef.EMPTY_BYTES singleton, so no array is retained for it.
                if (term.length == 0) {
                    sharedEmptyTermArray = true;
                    rounding += ARRAY_HEADER_BYTES + ASSUMED_ARRAY_PADDING_BYTES;
                } else {
                    termArrayBytes += arrayBytes(term.length);
                    rounding += holderBytes(term.length) - BYTES_REF_BYTES - arrayBytes(term.length);
                }
            }
            // NOTE: a single term field keeps one term, which the tracking codec records once, but the estimate charges
            // two holders for every field.
            if (terms.size() == 1) {
                singleTermFields++;
                rounding += holderBytes(0);
            }
            if (FORMATS_CHARGED_A_ROOT_CODE.contains(format)) {
                rounding += holderBytes(PostingsReaderHeapEstimator.ObjectLayout.fstRootCodeBytes(terms));
            }
        }
        if (sharedEmptyTermArray) {
            termArrayBytes += arrayBytes(0);
        }
        int rootCodeFields = accumulator.rootCodes.size();
        rounding -= rootCodeFields * BYTES_REF_BYTES + byteArrays.bytes - termArrayBytes;
        for (int fields : fieldsPerBlockTreeFormat.values()) {
            rounding += fields * ASSUMED_HASH_SLOTS_PER_ENTRY * (Integer.BYTES + REFERENCE_BYTES) - intObjectHashMapBufferBytes(fields);
        }
        rounding += 2 * hashMapRoundingBytes(bloomFilterFields) + hashMapRoundingBytes(completionFields);
        rounding += (completionFields - accumulator.loadedSuggesters) * LOADED_SUGGESTER_BYTES + accumulator.plainHashMapNodeRounding;
        String trackedBytes = segmentReader.getSegmentInfo().info.getAttribute(
            TrackingPostingsInMemoryBytesCodec.IN_MEMORY_POSTINGS_BYTES_KEY
        );
        if (trackedBytes != null) {
            assertThat(
                "the tracking codec records the min and max term length of every field",
                Long.parseLong(trackedBytes),
                equalTo(termBytes)
            );
        }
        return new Measurement(
            label,
            fieldsWithTerms,
            formats.size(),
            rootCodeFields,
            singleTermFields,
            accumulator.loadedSuggesters,
            accumulator.treeNodes,
            byteArrays.largest,
            PostingsReaderHeapEstimator.estimateFieldOverheadBytes(segmentReader) + termBytes,
            retained,
            rounding
        );
    }

    private static long holderBytes(long contentBytes) {
        return BYTES_REF_BYTES + ARRAY_HEADER_BYTES + ASSUMED_ARRAY_PADDING_BYTES + contentBytes;
    }

    private static long arrayBytes(long length) {
        return RamUsageEstimator.alignObjectSize(ARRAY_HEADER_BYTES + length);
    }

    private static long intObjectHashMapBufferBytes(int fields) {
        int capacity = new IntObjectHashMap<>(fields).keys.length;
        return arrayBytes(Integer.BYTES * capacity) + arrayBytes(REFERENCE_BYTES * capacity);
    }

    private static long hashMapRoundingBytes(int entries) {
        return entries * ASSUMED_HASH_SLOTS_PER_ENTRY * REFERENCE_BYTES - hashMapTableBytes(entries);
    }

    private static long hashMapTableBytes(int entries) {
        if (entries == 0) {
            return 0;
        }
        int capacity = 16;
        while (entries > capacity * 0.75) {
            capacity <<= 1;
        }
        return arrayBytes(REFERENCE_BYTES * capacity);
    }

    private static PostingsFormat bloomFilterOver(PostingsFormat delegate) {
        return new ES87BloomFilterPostingsFormat(BigArrays.NON_RECYCLING_INSTANCE, field -> delegate);
    }

    private Set<String> postingsFormatsElasticsearchWrites() throws IOException {
        Set<String> written = new HashSet<>();
        for (String name : PostingsFormat.availablePostingsFormats()) {
            if (PostingsFormat.forName(name).getClass().getName().startsWith("org.elasticsearch.")) {
                written.add(name);
            }
        }
        MapperService mapperService = MapperTestUtils.newMapperService(xContentRegistry(), createTempDir(), Settings.EMPTY, "test");
        mapperService.merge("_doc", new CompressedXContent("""
            {
                "properties": {
                    "suggest": {
                        "type": "completion"
                    }
                }
            }
            """), MapperService.MergeReason.MAPPING_UPDATE);
        PerFieldFormatSupplier formatSupplier = new PerFieldFormatSupplier(mapperService, BigArrays.NON_RECYCLING_INSTANCE, null);
        for (String field : List.of("_id", "suggest", "field")) {
            written.add(formatSupplier.getPostingsFormatForField(field).getName());
        }
        return written;
    }

    private static IndexWriterConfig routingEveryFieldTo(PostingsFormat format) {
        IndexWriterConfig config = new IndexWriterConfig();
        config.setCodec(new TrackingPostingsInMemoryBytesCodec(new Lucene104Codec() {
            @Override
            public PostingsFormat getPostingsFormatForField(String field) {
                return format;
            }
        }));
        config.setMaxBufferedDocs(IndexWriterConfig.DISABLE_AUTO_FLUSH);
        config.setRAMBufferSizeMB(256);
        return config;
    }

    private static Document sameTermInEveryField(String term) {
        Document document = new Document();
        for (int field = 0; field < NUM_FIELDS; field++) {
            document.add(new StringField("field_" + field, term, Store.NO));
        }
        return document;
    }

    private static Document stringFieldsDocument(int numFields, String valueSuffix) {
        Document document = new Document();
        for (int field = 0; field < numFields; field++) {
            document.add(new StringField("field_" + field, randomValue(field, valueSuffix), Store.NO));
        }
        return document;
    }

    private static Document suggestFieldsDocument(int numFields, String valueSuffix) {
        List<String> names = new ArrayList<>(numFields);
        for (int field = 0; field < numFields; field++) {
            names.add("field_" + field);
        }
        return suggestFieldsDocument(names, valueSuffix);
    }

    private static Document suggestFieldsDocument(List<String> names, String valueSuffix) {
        Document document = new Document();
        for (int field = 0; field < names.size(); field++) {
            document.add(new SuggestField(names.get(field), randomValue(field, valueSuffix), 1));
        }
        return document;
    }

    // NOTE: "Aa" and "BB" have the same String hash, so every combination of eight of them lands in one HashMap bucket.
    private static List<String> collidingFieldNames(int numFields) {
        List<String> names = new ArrayList<>(numFields);
        for (int field = 0; field < numFields; field++) {
            StringBuilder name = new StringBuilder();
            for (int bit = 0; bit < 8; bit++) {
                name.append((field >> bit & 1) == 0 ? "Aa" : "BB");
            }
            names.add(name.toString());
        }
        return names;
    }

    private static IndexableField indexedField(PostingsFormat format, String name, String value) {
        boolean completion = format instanceof Completion104PostingsFormat || format instanceof Completion101PostingsFormat;
        return completion ? new SuggestField(name, value, 1) : new StringField(name, value, Store.NO);
    }

    private static String randomValue(int field, String valueSuffix) {
        return "value_" + field + valueSuffix + "_" + randomAlphaOfLengthBetween(0, 20);
    }

    private static List<Document> documentsAboveTheRootBlockSize(PostingsFormat format) {
        int numDocs = 2 * Lucene90BlockTreeTermsWriter.DEFAULT_MAX_BLOCK_SIZE;
        int numFields = randomIntBetween(1, 5);
        List<Document> documents = new ArrayList<>(numDocs);
        for (int doc = 0; doc < numDocs; doc++) {
            Document document = new Document();
            for (int field = 0; field < numFields; field++) {
                document.add(indexedField(format, "field_" + field, "value_" + doc));
            }
            documents.add(document);
        }
        return documents;
    }

    private static void withSingleSegment(
        IndexWriterConfig config,
        List<Document> documents,
        CheckedConsumer<SegmentReader, IOException> test
    ) throws IOException {
        try (Directory directory = newDirectory()) {
            withSingleSegment(directory, config, documents, test);
        }
    }

    private static void withSingleSegment(
        Directory directory,
        IndexWriterConfig config,
        List<Document> documents,
        CheckedConsumer<SegmentReader, IOException> test
    ) throws IOException {
        try (IndexWriter writer = new IndexWriter(directory, config)) {
            for (Document document : documents) {
                writer.addDocument(document);
            }
            writer.commit();
        }
        try (DirectoryReader reader = DirectoryReader.open(directory)) {
            assertThat(reader.leaves().size(), equalTo(1));
            test.accept((SegmentReader) reader.leaves().get(0).reader());
        }
    }

    private static Directory countingAccesses(Directory directory, AtomicInteger reads, AtomicInteger prefetches) {
        return new FilterDirectory(directory) {
            @Override
            public IndexInput openInput(String name, IOContext context) throws IOException {
                return new AccessCountingIndexInput(super.openInput(name, context), reads, prefetches);
            }
        };
    }

    private static final class ByteArrays {
        long bytes;
        long largest;
    }

    private record RootCode(Terms terms, int length) {}

    /**
     * Sizes JDK maps and lists from their real class layouts and capacities instead of {@link RamUsageTester}'s shallow plus
     * contents approximation, records every {@code byte[]} so that the term and root code arrays can be told apart from the
     * rest, keeps the root code of every Lucene 9.0 block tree {@link FieldReader} so that the bound can be checked against
     * it, and skips what the segment reader owns or shares: inputs, field infos, field name strings, singletons and the doc
     * values producer the synthetic {@code _id} format opens.
     */
    private static final class PostingsReaderAccumulator extends RamUsageTester.Accumulator {

        private static final long ARRAY_LIST_BYTES = RamUsageEstimator.shallowSizeOfInstance(ArrayList.class);

        private final ByteArrays byteArrays;
        private final List<RootCode> rootCodes = new ArrayList<>();
        private int loadedSuggesters;
        private int treeNodes;
        private long plainHashMapNodeRounding;

        PostingsReaderAccumulator(ByteArrays byteArrays) {
            this.byteArrays = byteArrays;
        }

        @Override
        public long accumulateObject(Object object, long shallowSize, Map<Field, Object> fieldValues, Collection<Object> queue) {
            if (object instanceof NRTSuggester) {
                loadedSuggesters++;
            }
            if (object instanceof FieldReader fieldReader) {
                for (Map.Entry<Field, Object> fieldValue : fieldValues.entrySet()) {
                    if (fieldValue.getKey().getName().equals("rootCode")) {
                        rootCodes.add(new RootCode(fieldReader, ((BytesRef) fieldValue.getValue()).length));
                    }
                }
            }
            for (Object value : fieldValues.values()) {
                if (isRetainedByPostingsReader(value)) {
                    queue.add(value);
                }
            }
            return shallowSize;
        }

        @Override
        public long accumulateArray(Object array, long shallowSize, List<Object> values, Collection<Object> queue) {
            for (Object value : values) {
                if (isRetainedByPostingsReader(value)) {
                    queue.add(value);
                }
            }
            if (array instanceof byte[]) {
                byteArrays.bytes += shallowSize;
                byteArrays.largest = Math.max(byteArrays.largest, shallowSize);
                return shallowSize;
            }
            if (array instanceof HashMap<?, ?> map) {
                long entryBytes = 0;
                for (Map.Entry<?, ?> entry : map.entrySet()) {
                    long nodeBytes = RamUsageEstimator.shallowSizeOf(entry);
                    entryBytes += nodeBytes;
                    plainHashMapNodeRounding += HASH_MAP_TREE_NODE_BYTES - nodeBytes;
                    if (entry.getClass().getName().equals("java.util.HashMap$TreeNode")) {
                        treeNodes++;
                    }
                }
                return shallowSize - 2 * ARRAY_HEADER_BYTES + entryBytes + hashMapTableBytes(map.size());
            }
            if (array instanceof TreeMap<?, ?> map) {
                return shallowSize - 2 * ARRAY_HEADER_BYTES + map.size() * TREE_MAP_ENTRY_BYTES;
            }
            if (array instanceof List<?> list) {
                long backingList = array instanceof ArrayList<?> ? 0 : ARRAY_LIST_BYTES;
                return shallowSize - 2 * ARRAY_HEADER_BYTES + backingList + arrayBytes(REFERENCE_BYTES * list.size());
            }
            return shallowSize;
        }
    }

    private static final class AccessCountingIndexInput extends FilterIndexInput {

        private final AtomicInteger reads;
        private final AtomicInteger prefetches;

        AccessCountingIndexInput(IndexInput in, AtomicInteger reads, AtomicInteger prefetches) {
            super("access counting " + in, in);
            this.reads = reads;
            this.prefetches = prefetches;
        }

        @Override
        public byte readByte() throws IOException {
            reads.incrementAndGet();
            return super.readByte();
        }

        @Override
        public void readBytes(byte[] bytes, int offset, int length) throws IOException {
            reads.incrementAndGet();
            super.readBytes(bytes, offset, length);
        }

        @Override
        public void prefetch(long offset, long length) throws IOException {
            prefetches.incrementAndGet();
            super.prefetch(offset, length);
        }

        @Override
        public IndexInput slice(String sliceDescription, long offset, long length) throws IOException {
            return new AccessCountingIndexInput(super.slice(sliceDescription, offset, length), reads, prefetches);
        }

        @Override
        public IndexInput clone() {
            return new AccessCountingIndexInput(super.clone(), reads, prefetches);
        }
    }

    private static boolean isRetainedByPostingsReader(Object value) {
        return (value instanceof IndexInput
            || value instanceof FieldInfos
            || value instanceof FieldInfo
            || value instanceof String
            || value instanceof PositiveIntOutputs
            || value instanceof ByteSequenceOutputs
            || value instanceof PostingsFormat
            || value instanceof Codec
            || value instanceof Directory
            || value instanceof SegmentInfo
            || value instanceof SegmentReadState
            || value instanceof BigArrays
            || value instanceof LongAdder
            || value instanceof DocValuesProducer) == false;
    }
}
