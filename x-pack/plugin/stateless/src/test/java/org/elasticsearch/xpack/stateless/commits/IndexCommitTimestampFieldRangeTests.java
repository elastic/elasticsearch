/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.apache.lucene.codecs.lucene104.Lucene104Codec;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.IndexCommit;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoDeletionPolicy;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.SoftDeletesDirectoryReaderWrapper;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.TieredMergePolicy;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.store.Directory;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Streams;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.codec.ElasticsearchStoredFieldsFormat;
import org.elasticsearch.index.codec.PerFieldMapperCodec;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.DocumentMapper;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.ProvidedIdFieldMapper;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.index.mapper.TimeSeriesRoutingHashFieldMapper;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.store.LuceneFilesExtensions;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.stateless.engine.IndexEngine;
import org.elasticsearch.xpack.stateless.engine.LuceneSegmentsMetadata;
import org.elasticsearch.xpack.stateless.lucene.StatelessCommitRef;
import org.elasticsearch.xpack.stateless.test.FakeStatelessNode;

import java.io.IOException;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.elasticsearch.xpack.stateless.commits.VirtualBatchedCompoundCommitTests.deserializeBatchedCompoundCommit;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

public class IndexCommitTimestampFieldRangeTests extends MapperServiceTestCase {

    public void testFieldValueRangeForTimeSeriesModeWithCFS() throws Exception {
        testFieldValueRange(true, IndexMode.TIME_SERIES);
    }

    public void testFieldValueRangeForTimeSeriesModeNoCFS() throws Exception {
        testFieldValueRange(false, IndexMode.TIME_SERIES);
    }

    public void testFieldValueRangeForLogsDBModeWithCFS() throws Exception {
        testFieldValueRange(true, IndexMode.LOGSDB);
    }

    public void testFieldValueRangeForLogsDBModeNoCFS() throws Exception {
        testFieldValueRange(false, IndexMode.LOGSDB);
    }

    public void testFieldValueRangeForStandardModeWithCFS() throws Exception {
        testFieldValueRange(true, IndexMode.STANDARD);
    }

    public void testFieldValueRangeForStandardModeNoCFS() throws Exception {
        testFieldValueRange(false, IndexMode.STANDARD);
    }

    public void testFieldValueRangeForLookupModeWithCFS() throws Exception {
        testFieldValueRange(true, IndexMode.LOOKUP);
    }

    public void testFieldValueRangeForLookupModeNoCFS() throws Exception {
        testFieldValueRange(false, IndexMode.LOOKUP);
    }

    public void testFieldValueRangeForColumnarModeWithCFS() throws Exception {
        testFieldValueRange(true, IndexMode.COLUMNAR);
    }

    public void testFieldValueRangeForColumnarModeNoCFS() throws Exception {
        testFieldValueRange(false, IndexMode.COLUMNAR);
    }

    public void testFieldValueRangeForColumnarLogsdbModeWithCFS() throws Exception {
        testFieldValueRange(true, IndexMode.LOGSDB_COLUMNAR);
    }

    public void testFieldValueRangeForColumnarLogsdbModeNoCFS() throws Exception {
        testFieldValueRange(false, IndexMode.LOGSDB_COLUMNAR);
    }

    public void testFieldValueRangeForDocumentVectordbModeWithCFS() throws Exception {
        testFieldValueRange(true, IndexMode.VECTORDB_DOCUMENT);
    }

    public void testFieldValueRangeForDocumentVectordbModeWithNoCFS() throws Exception {
        testFieldValueRange(false, IndexMode.VECTORDB_DOCUMENT);
    }

    public void testFieldValueRangeForColumnarVectordbModeWithCFS() throws Exception {
        testFieldValueRange(true, IndexMode.VECTORDB_COLUMNAR);
    }

    public void testFieldValueRangeForColumnarVectordbModeWithNoCFS() throws Exception {
        testFieldValueRange(false, IndexMode.VECTORDB_COLUMNAR);
    }

    public void testSoftDeletesAreAlmostAlwaysDisregardedForTimestampRange() throws Exception {
        IndexMode indexMode = randomFrom(IndexMode.availableModes());
        DocumentMapper mapper = getDocumentMapper(indexMode);
        boolean useCFS = randomBoolean();
        IndexWriterConfig indexWriterConfig = getIndexWriterConfig(useCFS, randomBoolean());
        IndexCommit previousCommit = null;
        try (Directory directory = newDirectory()) {
            try (IndexWriter indexWriter = new IndexWriter(directory, indexWriterConfig)) {
                String docId1 = indexMode == IndexMode.TIME_SERIES ? TimeSeriesRoutingHashFieldMapper.encode(1) : "docId1";
                long timestamp1 = randomLongBetween(10_000L, 1_000_000L);
                indexWriter.addDocument(mapper.parse(source(docId1, b -> { b.field("@timestamp", timestamp1); }, null)).rootDoc());
                String docId2 = indexMode == IndexMode.TIME_SERIES ? TimeSeriesRoutingHashFieldMapper.encode(2) : "docId2";
                long timestamp2 = randomLongBetween(10_000L, 1_000_000L);
                indexWriter.addDocument(mapper.parse(source(docId2, b -> { b.field("@timestamp", timestamp2); }, null)).rootDoc());
                boolean doc1Deleted = randomBoolean();
                deleteDoc(doc1Deleted ? docId1 : docId2, indexWriter, indexMode, mapper);
                indexWriter.commit();
                try (DirectoryReader indexReader = DirectoryReader.open(indexWriter)) {
                    assertThat(totalDocCount(indexReader), equalTo(1));
                    IndexCommit currentCommit = indexReader.getIndexCommit();
                    // the deletion of docId1 or docId2 is effectively ignored
                    assertTimestampRange(
                        previousCommit,
                        currentCommit,
                        mapper.mappers().getTimestampFieldType(),
                        Math.min(timestamp1, timestamp2),
                        Math.max(timestamp1, timestamp2),
                        useCFS
                    );
                    previousCommit = currentCommit;
                }
                String docId3 = indexMode == IndexMode.TIME_SERIES ? TimeSeriesRoutingHashFieldMapper.encode(3) : "docId3";
                long timestamp3 = randomLongBetween(10_000L, 1_000_000L);
                indexWriter.addDocument(mapper.parse(source(docId3, b -> { b.field("@timestamp", timestamp3); }, null)).rootDoc());
                // create a 1-doc segment
                indexWriter.flush();
                String docId4 = indexMode == IndexMode.TIME_SERIES ? TimeSeriesRoutingHashFieldMapper.encode(4) : "docId4";
                long timestamp4 = randomLongBetween(10_000L, 1_000_000L);
                indexWriter.addDocument(mapper.parse(source(docId4, b -> { b.field("@timestamp", timestamp4); }, null)).rootDoc());
                deleteDoc(doc1Deleted ? docId2 : docId1, indexWriter, indexMode, mapper);
                // delete doc from the previous 1-doc segment
                deleteDoc(docId3, indexWriter, indexMode, mapper);
                indexWriter.commit();
                try (DirectoryReader indexReader = DirectoryReader.open(indexWriter)) {
                    assertThat(totalDocCount(indexReader), equalTo(1));
                    IndexCommit currentCommit = indexReader.getIndexCommit();
                    // the deletion of docId3 is indeed effective (not ignored) because the whole segment is deleted
                    assertTimestampRange(
                        previousCommit,
                        currentCommit,
                        mapper.mappers().getTimestampFieldType(),
                        timestamp4,
                        timestamp4,
                        useCFS
                    );
                    // both docId1 and docId2 are deleted by this point
                    assertTimestampRange(null, currentCommit, mapper.mappers().getTimestampFieldType(), timestamp4, timestamp4, useCFS);
                }
            }
        }
    }

    public void testFieldValueRangeForBatchedCompoundCommit() throws Exception {
        IndexMode indexMode = randomFrom(IndexMode.availableModes());
        DocumentMapper mapper = getDocumentMapper(indexMode);
        boolean useCFS = randomBoolean();
        Map<String, BlobLocation> uploadedBlobLocations = new HashMap<>();

        var primaryTerm = 1;
        AtomicInteger docId = new AtomicInteger();
        try (var fakeNode = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm)) {
            var numberOfBatchedCompoundCommits = randomIntBetween(1, 5);
            for (int batchNumber = 0; batchNumber < numberOfBatchedCompoundCommits; batchNumber++) {
                var numberOfNewCommits = randomIntBetween(1, 5);
                List<Long> timestampInCommits = randomList(
                    numberOfNewCommits,
                    numberOfNewCommits,
                    () -> randomLongBetween(10_000L, 1_000_000L) // make sure timestamp doesn't look like a year (has more than 4 digits)
                );
                IndexWriterConfig indexWriterConfig = getIndexWriterConfig(useCFS, false);
                var indexCommits = fakeNode.generateIndexCommits(numberOfNewCommits, false, null, generation -> {}, (commitId) -> {
                    try {
                        return List.of(
                            mapper.parse(
                                source(
                                    indexMode == IndexMode.TIME_SERIES
                                        ? TimeSeriesRoutingHashFieldMapper.encode(docId.incrementAndGet())
                                        : String.valueOf(docId.incrementAndGet()),
                                    b -> {
                                        b.field("@timestamp", timestampInCommits.get(commitId));
                                    },
                                    null
                                )
                            ).rootDoc()
                        );
                    } catch (IOException e) {
                        fail(e);
                        return null;
                    }
                }, indexWriterConfig);

                long firstCommitGeneration = indexCommits.get(0).getGeneration();
                var virtualBatchedCompoundCommit = new VirtualBatchedCompoundCommit(
                    fakeNode.shardId,
                    fakeNode.indexingStore.directory(),
                    "node-id",
                    primaryTerm,
                    firstCommitGeneration,
                    uploadedBlobLocations::get,
                    ESTestCase::randomNonNegativeLong,
                    fakeNode.sharedCacheService.getRegionSize(),
                    randomIntBetween(0, fakeNode.sharedCacheService.getRegionSize())
                );
                for (StatelessCommitRef statelessCommitRef : indexCommits) {
                    assertTrue(
                        virtualBatchedCompoundCommit.appendCommit(
                            statelessCommitRef,
                            randomBoolean(),
                            new LuceneSegmentsMetadata(
                                readTimestampFieldValueRangeAcrossAdditionalSegments(statelessCommitRef, mapper.mappers()),
                                Map.of()
                            )
                        )
                    );
                }
                virtualBatchedCompoundCommit.freeze();

                try (BytesStreamOutput output = new BytesStreamOutput()) {
                    assertTrue(virtualBatchedCompoundCommit.isFrozen());
                    try (var frozenInputStream = virtualBatchedCompoundCommit.getFrozenInputStreamForUpload()) {
                        Streams.copy(frozenInputStream, output, false);
                    }
                    var batchedCompoundCommit = virtualBatchedCompoundCommit.getFrozenBatchedCompoundCommit();
                    virtualBatchedCompoundCommit.close();
                    BatchedCompoundCommit deserializedBatchedCompoundCommit = deserializeBatchedCompoundCommit(
                        virtualBatchedCompoundCommit.getBlobName(),
                        output
                    );
                    assertEquals(batchedCompoundCommit, deserializedBatchedCompoundCommit);

                    for (int i = 0; i < deserializedBatchedCompoundCommit.compoundCommits().size(); i++) {
                        StatelessCompoundCommit compoundCommit = deserializedBatchedCompoundCommit.compoundCommits().get(i);
                        // Update uploaded blob locations that can be used in the next batched compound commits
                        uploadedBlobLocations.putAll(compoundCommit.commitFiles());

                        Map<String, BlobLocation> commitFiles = compoundCommit.commitFiles();
                        // Make sure that all internal files are on the same blob
                        Set<String> internalFiles = compoundCommit.getInternalFiles();
                        internalFiles.forEach(f -> assertEquals(virtualBatchedCompoundCommit.getBlobName(), commitFiles.get(f).blobName()));
                        // Check that internalFiles are sorted according to the file size and name
                        assertThat(
                            internalFiles.stream().sorted(Comparator.comparingLong(e -> commitFiles.get(e).offset())).toList(),
                            equalTo(
                                internalFiles.stream()
                                    .sorted(Comparator.<String>comparingLong(e -> commitFiles.get(e).fileLength()).thenComparing(it -> it))
                                    .toList()
                            )
                        );

                        // all docs have a timestamp field (and mapping correctly interprets it as such)
                        assertNotNull(compoundCommit.timestampFieldValueRange());
                        // commits only have a single doc (that's neither merged nor deleted)
                        assertThat(
                            compoundCommit.timestampFieldValueRange().minMillis(),
                            equalTo(compoundCommit.timestampFieldValueRange().maxMillis())
                        );
                        assertThat(compoundCommit.timestampFieldValueRange().minMillis(), equalTo(timestampInCommits.get(i)));
                    }
                }
            }
        }
    }

    private void testFieldValueRange(boolean useCFS, IndexMode indexMode) throws Exception {
        DocumentMapper mapper = getDocumentMapper(indexMode);
        IndexWriterConfig indexWriterConfig = getIndexWriterConfig(useCFS, randomBoolean());
        int docCount = randomIntBetween(1, 100);
        // how often (in no of indexed docs) to commit
        int commitEveryNDocCount = randomIntBetween(1, 10);
        // how often (in no of indexed docs) to flush (create another segment without creating a commit point)
        int flushEveryNDocCount = randomIntBetween(1, 10);
        long minTimestamp = Long.MAX_VALUE;
        long maxTimestamp = Long.MIN_VALUE;
        IndexCommit previousCommit = null;
        try (Directory directory = newDirectory()) {
            try (IndexWriter indexWriter = new IndexWriter(directory, indexWriterConfig)) {
                for (int i = 0; i < docCount; i++) {
                    // make sure timestamp doesn't look like a year
                    long timestamp = randomLongBetween(10_000L, 1_000_000L);
                    String docId = indexMode == IndexMode.TIME_SERIES ? TimeSeriesRoutingHashFieldMapper.encode(i) : randomUUID();
                    indexWriter.addDocument(mapper.parse(source(docId, b -> { b.field("@timestamp", timestamp); }, null)).rootDoc());
                    flushEveryNDocCount--;
                    commitEveryNDocCount--;
                    minTimestamp = Long.min(minTimestamp, timestamp);
                    maxTimestamp = Long.max(maxTimestamp, timestamp);
                    // create new segment
                    if (flushEveryNDocCount <= 0) {
                        indexWriter.flush();
                        flushEveryNDocCount = randomIntBetween(1, 10);
                    }
                    // create new generation
                    if (commitEveryNDocCount <= 0) {
                        indexWriter.commit();
                        try (DirectoryReader indexReader = DirectoryReader.open(indexWriter)) {
                            IndexCommit currentCommit = indexReader.getIndexCommit();
                            assertTimestampRange(
                                previousCommit,
                                currentCommit,
                                mapper.mappers().getTimestampFieldType(),
                                minTimestamp,
                                maxTimestamp,
                                useCFS
                            );
                            previousCommit = currentCommit;
                        }
                        minTimestamp = Long.MAX_VALUE;
                        maxTimestamp = Long.MIN_VALUE;
                        commitEveryNDocCount = randomIntBetween(1, 10);
                    }
                }
            }
            try (
                DirectoryReader indexReader = new SoftDeletesDirectoryReaderWrapper(
                    DirectoryReader.open(directory),
                    Lucene.SOFT_DELETES_FIELD
                )
            ) {
                IndexCommit currentCommit = indexReader.getIndexCommit();
                assertTimestampRange(
                    previousCommit,
                    currentCommit,
                    mapper.mappers().getTimestampFieldType(),
                    minTimestamp,
                    maxTimestamp,
                    useCFS
                );
            }
        }
    }

    public void testTimestampFieldValuesOfASingleSegment() throws Exception {
        IndexMode indexMode = randomFrom(IndexMode.availableModes());
        DocumentMapper mapper = getDocumentMapper(indexMode);
        var timestampFieldType = mapper.mappers().getTimestampFieldType();
        boolean useCFS = randomBoolean();
        try (Directory directory = newDirectory()) {
            long minTimestamp = Long.MAX_VALUE;
            long maxTimestamp = Long.MIN_VALUE;
            IndexEngine.SegmentTimestampFieldValues values;
            Set<String> segmentNames;
            try (IndexWriter indexWriter = new IndexWriter(directory, getIndexWriterConfig(useCFS, false))) {
                // a segment with the timestamp field
                final int numDocs = between(1, 10);
                for (int i = 0; i < numDocs; i++) {
                    long timestamp = randomLongBetween(10_000L, 1_000_000L);
                    String docId = indexMode == IndexMode.TIME_SERIES ? TimeSeriesRoutingHashFieldMapper.encode(i) : randomUUID();
                    indexWriter.addDocument(mapper.parse(source(docId, b -> b.field("@timestamp", timestamp), null)).rootDoc());
                    minTimestamp = Math.min(minTimestamp, timestamp);
                    maxTimestamp = Math.max(maxTimestamp, timestamp);
                }
                indexWriter.flush();
                // a segment without it
                Document withoutTimestamp = new Document();
                withoutTimestamp.add(new StringField("keepalive", "1", Field.Store.NO));
                indexWriter.addDocument(withoutTimestamp);

                // the segments are read before any commit references them
                try (var reader = DirectoryReader.open(indexWriter)) {
                    assertThat(reader.leaves().size(), equalTo(2));
                    var withTimestamp = Lucene.segmentReader(reader.leaves().get(0).reader()).getSegmentInfo();
                    var withoutTimestampSegment = Lucene.segmentReader(reader.leaves().get(1).reader()).getSegmentInfo();
                    assertThat(withTimestamp.info.getUseCompoundFile(), equalTo(useCFS));
                    assertThat(withoutTimestampSegment.info.getUseCompoundFile(), equalTo(useCFS));

                    values = IndexEngine.readTimestampFieldValuesOfSegment(directory, withTimestamp, timestampFieldType);
                    assertNotNull(values);
                    assertThat(
                        IndexEngine.toTimestampFieldValueRange(values.minValue(), values.maxValue(), timestampFieldType),
                        equalTo(new TimestampFieldValueRange(minTimestamp, maxTimestamp))
                    );
                    // the segment without the field does not contribute any value
                    assertNull(IndexEngine.readTimestampFieldValuesOfSegment(directory, withoutTimestampSegment, timestampFieldType));
                    segmentNames = Set.of(withTimestamp.info.name, withoutTimestampSegment.info.name);
                }
                indexWriter.commit();
            }

            // the per segment values are what the commit based function combines
            var commit = DirectoryReader.listCommits(directory).getFirst();
            assertThat(
                IndexEngine.readLuceneSegmentsMetadata(commit, segmentNames, timestampFieldType).timestampFieldValueRange(),
                equalTo(IndexEngine.toTimestampFieldValueRange(values.minValue(), values.maxValue(), timestampFieldType))
            );
        }
    }

    public void testFilesOfMergedSegmentsAreReported() throws Exception {
        IndexMode indexMode = randomFrom(IndexMode.availableModes());
        DocumentMapper mapper = getDocumentMapper(indexMode);
        var timestampFieldType = mapper.mappers().getTimestampFieldType();
        boolean useCFS = randomBoolean();
        var indexWriterConfig = getIndexWriterConfig(useCFS, false);
        // unlike the other tests, this one needs a merge, which is only triggered explicitly
        var mergePolicy = new TieredMergePolicy();
        mergePolicy.setNoCFSRatio(useCFS ? 1.0D : 0.0D);
        mergePolicy.setMaxCFSSegmentSizeMB(useCFS ? Double.POSITIVE_INFINITY : 0.0D);
        indexWriterConfig.setMergePolicy(mergePolicy);

        try (Directory directory = newDirectory()) {
            long minTimestamp = Long.MAX_VALUE;
            long maxTimestamp = Long.MIN_VALUE;
            SegmentCommitInfo mergedSegment;
            String flushedSegmentName;
            try (IndexWriter indexWriter = new IndexWriter(directory, indexWriterConfig)) {
                // two flushed segments that are merged into a single one
                for (int i = 0; i < 2; i++) {
                    long timestamp = randomLongBetween(10_000L, 1_000_000L);
                    addDocWithTimestamp(indexWriter, mapper, indexMode, i, timestamp);
                    minTimestamp = Math.min(minTimestamp, timestamp);
                    maxTimestamp = Math.max(maxTimestamp, timestamp);
                    indexWriter.flush();
                }
                indexWriter.forceMerge(1);
                indexWriter.commit();
                try (var reader = DirectoryReader.open(indexWriter)) {
                    assertThat(reader.leaves().size(), equalTo(1));
                    mergedSegment = Lucene.segmentReader(reader.leaves().get(0).reader()).getSegmentInfo();
                }

                // a segment that is flushed, and not the result of a merge
                long timestamp = randomLongBetween(10_000L, 1_000_000L);
                addDocWithTimestamp(indexWriter, mapper, indexMode, 2, timestamp);
                minTimestamp = Math.min(minTimestamp, timestamp);
                maxTimestamp = Math.max(maxTimestamp, timestamp);
                indexWriter.flush();
                indexWriter.commit();
                try (var reader = DirectoryReader.open(indexWriter)) {
                    assertThat(reader.leaves().size(), equalTo(2));
                    flushedSegmentName = reader.leaves()
                        .stream()
                        .map(leaf -> Lucene.segmentReader(leaf.reader()).getSegmentInfo().info.name)
                        .filter(name -> name.equals(mergedSegment.info.name) == false)
                        .findFirst()
                        .orElseThrow();
                }
            }

            var commit = DirectoryReader.listCommits(directory).getLast();
            var mergedFiles = Set.copyOf(mergedSegment.files());
            long mergedFilesSizeInBytes = 0L;
            for (var mergedFile : mergedFiles) {
                mergedFilesSizeInBytes += directory.fileLength(mergedFile);
            }
            assertThat(mergedFilesSizeInBytes, greaterThan(0L));
            var allSegmentNames = Set.of(mergedSegment.info.name, flushedSegmentName);
            // the merged segment is reported keyed by its name, with its total size (which matches the sum of its files' lengths)
            var expectedMergedSegments = Map.of(mergedSegment.info.name, mergedFilesSizeInBytes);

            // the merged segment is reported with its total size, and the flushed segment is not
            var infos = IndexEngine.readLuceneSegmentsMetadata(commit, allSegmentNames, timestampFieldType, true);
            assertThat(infos.mergedSegmentSizesInBytes(), equalTo(expectedMergedSegments));
            assertThat(infos.timestampFieldValueRange(), equalTo(new TimestampFieldValueRange(minTimestamp, maxTimestamp)));

            // only the segments of the subset are considered
            var flushedOnly = IndexEngine.readLuceneSegmentsMetadata(commit, Set.of(flushedSegmentName), timestampFieldType, true);
            assertThat(flushedOnly.mergedSegmentSizesInBytes(), anEmptyMap());
            var mergedOnly = IndexEngine.readLuceneSegmentsMetadata(commit, Set.of(mergedSegment.info.name), timestampFieldType, true);
            assertThat(mergedOnly.mergedSegmentSizesInBytes(), equalTo(expectedMergedSegments));

            // the merged segment is reported even if there is no timestamp field
            var withoutTimestampField = IndexEngine.readLuceneSegmentsMetadata(commit, allSegmentNames, null, true);
            assertNull(withoutTimestampField.timestampFieldValueRange());
            assertThat(withoutTimestampField.mergedSegmentSizesInBytes(), equalTo(expectedMergedSegments));

            // when the collection of merged segments is disabled, the timestamp range is still computed but no merged segment is reported
            var collectionDisabled = IndexEngine.readLuceneSegmentsMetadata(commit, allSegmentNames, timestampFieldType, false);
            assertThat(collectionDisabled.timestampFieldValueRange(), equalTo(new TimestampFieldValueRange(minTimestamp, maxTimestamp)));
            assertThat(collectionDisabled.mergedSegmentSizesInBytes(), anEmptyMap());

            // with no timestamp field and the collection of merged segments disabled, nothing is read from the commit
            assertThat(IndexEngine.readLuceneSegmentsMetadata(commit, allSegmentNames, null, false), equalTo(LuceneSegmentsMetadata.EMPTY));

            // nothing to read
            assertThat(
                IndexEngine.readLuceneSegmentsMetadata(commit, Set.of(), timestampFieldType, randomBoolean()),
                equalTo(LuceneSegmentsMetadata.EMPTY)
            );
        }
    }

    public void testGenerationalFilesOfMergedSegmentsAreNotCountedInSize() throws Exception {
        IndexMode indexMode = randomFrom(IndexMode.availableModes());
        DocumentMapper mapper = getDocumentMapper(indexMode);
        var timestampFieldType = mapper.mappers().getTimestampFieldType();
        boolean useCFS = randomBoolean();
        var indexWriterConfig = getIndexWriterConfig(useCFS, false);
        var mergePolicy = new TieredMergePolicy();
        mergePolicy.setNoCFSRatio(useCFS ? 1.0D : 0.0D);
        mergePolicy.setMaxCFSSegmentSizeMB(useCFS ? Double.POSITIVE_INFINITY : 0.0D);
        indexWriterConfig.setMergePolicy(mergePolicy);

        try (Directory directory = newDirectory()) {
            try (IndexWriter indexWriter = new IndexWriter(directory, indexWriterConfig)) {
                for (int i = 0; i < 2; i++) {
                    String docId = indexMode == IndexMode.TIME_SERIES ? TimeSeriesRoutingHashFieldMapper.encode(i) : "docId" + i;
                    var doc = mapper.parse(source(docId, b -> b.field("@timestamp", randomLongBetween(10_000L, 1_000_000L)), null))
                        .rootDoc();
                    doc.add(new StringField("update_key", "key" + i, Field.Store.NO));
                    doc.add(new NumericDocValuesField("update_dv", 0L));
                    indexWriter.addDocument(doc);
                    indexWriter.flush();
                }
                indexWriter.forceMerge(1);

                // a doc values update applied to the merged segment before it is committed creates a generational file
                indexWriter.updateNumericDocValue(new Term("update_key", "key0"), "update_dv", 1L);
                indexWriter.commit();
            }

            var commit = DirectoryReader.listCommits(directory).getLast();
            var segmentInfos = Lucene.readSegmentInfos(commit);
            assertThat(segmentInfos.size(), equalTo(1));
            var mergedSegment = segmentInfos.info(0);
            assertTrue("expected a generational file", mergedSegment.getDocValuesGen() != -1L);
            assertThat(mergedSegment.files().size(), greaterThan(mergedSegment.info.files().size()));

            long expectedSize = 0L;
            for (var file : mergedSegment.info.files()) {
                expectedSize += directory.fileLength(file);
            }
            var infos = IndexEngine.readLuceneSegmentsMetadata(commit, Set.of(mergedSegment.info.name), timestampFieldType, true);
            assertThat(infos.mergedSegmentSizesInBytes(), equalTo(Map.of(mergedSegment.info.name, expectedSize)));
            assertThat(expectedSize, lessThan(mergedSegment.sizeInBytes()));
        }
    }

    public void testNoFilesAreReportedWithoutMerge() throws Exception {
        IndexMode indexMode = randomFrom(IndexMode.availableModes());
        DocumentMapper mapper = getDocumentMapper(indexMode);
        var timestampFieldType = mapper.mappers().getTimestampFieldType();
        try (Directory directory = newDirectory()) {
            Set<String> segmentNames = new HashSet<>();
            try (IndexWriter indexWriter = new IndexWriter(directory, getIndexWriterConfig(randomBoolean(), false))) {
                final int numSegments = between(1, 3);
                for (int i = 0; i < numSegments; i++) {
                    addDocWithTimestamp(indexWriter, mapper, indexMode, i, randomLongBetween(10_000L, 1_000_000L));
                    indexWriter.flush();
                }
                indexWriter.commit();
            }
            var commit = DirectoryReader.listCommits(directory).getLast();
            for (var segmentCommitInfo : Lucene.readSegmentInfos(commit)) {
                segmentNames.add(segmentCommitInfo.info.name);
            }
            var infos = IndexEngine.readLuceneSegmentsMetadata(commit, segmentNames, timestampFieldType, true);
            assertNotNull(infos.timestampFieldValueRange());
            assertThat(infos.mergedSegmentSizesInBytes(), anEmptyMap());
        }
    }

    private void addDocWithTimestamp(IndexWriter indexWriter, DocumentMapper mapper, IndexMode indexMode, int i, long timestamp)
        throws IOException {
        String docId = indexMode == IndexMode.TIME_SERIES ? TimeSeriesRoutingHashFieldMapper.encode(i) : "docId" + i;
        indexWriter.addDocument(mapper.parse(source(docId, b -> b.field("@timestamp", timestamp), null)).rootDoc());
    }

    public void testTimestampFieldValuesAreConvertedToMillis() {
        var millis = new DateFieldMapper.DateFieldType("@timestamp", DateFieldMapper.Resolution.MILLISECONDS);
        assertThat(IndexEngine.toTimestampFieldValueRange(1_234L, 5_678L, millis), equalTo(new TimestampFieldValueRange(1_234L, 5_678L)));

        // the range in milliseconds covers the range in nanoseconds: the minimum is rounded down and the maximum up
        var nanos = new DateFieldMapper.DateFieldType("@timestamp", DateFieldMapper.Resolution.NANOSECONDS);
        assertThat(
            IndexEngine.toTimestampFieldValueRange(1_234_567_890L, 5_678_000_001L, nanos),
            equalTo(new TimestampFieldValueRange(1_234L, 5_679L))
        );
        // dates before the epoch are rounded down too
        assertThat(IndexEngine.toTimestampFieldValueRange(-1_500_000L, -1L, nanos), equalTo(new TimestampFieldValueRange(-2L, 0L)));
    }

    public void testTimestampRangeIgnoresSegmentWithGhostTimestampField() throws Exception {
        IndexMode indexMode = randomFrom(IndexMode.TIME_SERIES, IndexMode.LOGSDB, IndexMode.LOGSDB_COLUMNAR);
        Settings.Builder settings = Settings.builder().put(IndexSettings.MODE.getKey(), indexMode.getName());
        if (indexMode == IndexMode.TIME_SERIES) {
            // Same time_series setup as getDocumentMapper
            settings.put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "uid").put(IndexSettings.SYNTHETIC_ID.getKey(), false);
        }
        MapperService mapperService = createMapperService(settings.build(), mapping(b -> {}));
        DocumentMapper mapper = mapperService.documentMapper();
        IndexWriterConfig indexWriterConfig = new IndexWriterConfig().setCodec(
            new PerFieldMapperCodec(
                Lucene104Codec.Mode.BEST_SPEED,
                ElasticsearchStoredFieldsFormat.Mode.LUCENE,
                ElasticsearchStoredFieldsFormat.Mode.LUCENE,
                mapperService,
                BigArrays.NON_RECYCLING_INSTANCE,
                null
            )
        );
        indexWriterConfig.setUseCompoundFile(false);
        try (Directory directory = newDirectory()) {
            try (IndexWriter indexWriter = new IndexWriter(directory, indexWriterConfig)) {
                Document survivor = new Document();
                survivor.add(new StringField("keepalive", "1", Field.Store.NO));
                indexWriter.addDocument(survivor);
                String docId = indexMode == IndexMode.TIME_SERIES ? TimeSeriesRoutingHashFieldMapper.encode(1) : "d1";
                ParsedDocument doc = mapper.parse(source(docId, b -> b.field("@timestamp", 12345L), null));
                indexWriter.addDocument(doc.rootDoc());
                indexWriter.commit();
                indexWriter.deleteDocuments(new Term(IdFieldMapper.NAME, Uid.encodeId(doc.id())));
                indexWriter.forceMerge(1);
                indexWriter.commit();
            }
            try (DirectoryReader indexReader = DirectoryReader.open(directory)) {
                IndexCommit commit = indexReader.getIndexCommit();

                assertThat(indexReader.leaves().size(), equalTo(1));
                var leafReader = indexReader.leaves().get(0).reader();
                FieldInfo timestampFieldInfo = leafReader.getFieldInfos().fieldInfo("@timestamp");
                assertNotNull("expected a ghost @timestamp field info", timestampFieldInfo);
                DocValuesSkipper skipper = leafReader.getDocValuesSkipper("@timestamp");
                assertNotNull(skipper);
                assertThat("expected an empty skipper (no live @timestamp values)", skipper.docCount(), equalTo(0));

                Set<String> subsetSegmentNames = new HashSet<>();
                for (var segmentCommitInfo : Lucene.readSegmentInfos(commit)) {
                    subsetSegmentNames.add(segmentCommitInfo.info.name);
                }

                assertNull(
                    IndexEngine.readLuceneSegmentsMetadata(commit, subsetSegmentNames, mapper.mappers().getTimestampFieldType())
                        .timestampFieldValueRange()
                );
            }
        }
    }

    private void deleteDoc(String docIdToDelete, IndexWriter indexWriter, IndexMode indexMode, DocumentMapper mapper) throws IOException {
        var providedIdMapper = mapper.mappers().getMapping().getMetadataMapperByClass(ProvidedIdFieldMapper.class);
        boolean useColumnarId = providedIdMapper != null && providedIdMapper.isColumnarMode();
        var deletedDoc = ParsedDocument.deleteTombstone(
            indexMode.isColumnar()
                ? SeqNoFieldMapper.SeqNoIndexOptions.DOC_VALUES_ONLY
                : SeqNoFieldMapper.SeqNoIndexOptions.POINTS_AND_DOC_VALUES,
            false,
            false,
            useColumnarId,
            docIdToDelete,
            null
        ).docs().get(0);
        var softDeletesField = Lucene.newSoftDeletesField();
        deletedDoc.add(softDeletesField);
        indexWriter.softUpdateDocument(new Term(IdFieldMapper.NAME, Uid.encodeId(docIdToDelete)), deletedDoc, softDeletesField);
    }

    private int totalDocCount(IndexReader indexReader) throws IOException {
        IndexSearcher indexSearcher = newSearcher(indexReader);
        var topDocs = indexSearcher.search(Queries.ALL_DOCS_INSTANCE, Integer.MAX_VALUE);
        return (int) topDocs.totalHits.value();
    }

    private DocumentMapper getDocumentMapper(IndexMode indexMode) throws IOException {
        if (indexMode == IndexMode.STANDARD
            || indexMode == IndexMode.LOOKUP
            || indexMode == IndexMode.COLUMNAR
            || indexMode == IndexMode.VECTORDB_DOCUMENT
            || indexMode == IndexMode.VECTORDB_COLUMNAR) {
            boolean nanosTimestampResolution = randomBoolean();
            // Strict columnar modes disable indexing by default; override explicitly so this test can read timestamp ranges via points.
            boolean strictColumnar = indexMode.isStrictColumnar();
            boolean allowStore = strictColumnar == false && randomBoolean();
            // Strict columnar rebuilds _source from doc values, so it cannot disable them; only randomize otherwise.
            boolean docValues = strictColumnar || randomBoolean();
            if (nanosTimestampResolution) {
                return createDocumentMapper(mapping(b -> {
                    b.startObject("@timestamp").field("type", "date_nanos").field("format", "epoch_millis");
                    if (strictColumnar) {
                        b.field("index", true);
                    }
                    b.field("doc_values", docValues).field("store", allowStore).endObject();
                }), indexMode);
            } else {
                return createDocumentMapper(mapping(b -> {
                    b.startObject("@timestamp").field("type", "date").field("format", "epoch_millis");
                    if (strictColumnar) {
                        b.field("index", true);
                    }
                    b.field("doc_values", docValues).field("store", allowStore).endObject();
                }), indexMode);
            }
        } else if (indexMode == IndexMode.TIME_SERIES) {
            // TIME_SERIES indexing modes use a fixed mapping for the @timestamp field
            // Synthetic id need cumbersome special care in test setup so we turn that
            // off in this test
            Settings settings = Settings.builder()
                .put(IndexSettings.MODE.getKey(), "time_series")
                .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "uid")
                .put(IndexSettings.SYNTHETIC_ID.getKey(), false)
                .build();
            return createMapperService(settings, mapping(b -> {})).documentMapper();
        } else {
            // LOGSDB and LOGSDB_COLUMNAR indexing modes use a fixed mapping for the @timestamp field
            return createDocumentMapper(mapping(b -> {}), indexMode);
        }
    }

    public static IndexWriterConfig getIndexWriterConfig(boolean useCFS, boolean deletePreviousCommits) {
        IndexWriterConfig indexWriterConfig = new IndexWriterConfig();
        indexWriterConfig.setUseCompoundFile(useCFS);
        if (deletePreviousCommits == false) {
            indexWriterConfig.setIndexDeletionPolicy(NoDeletionPolicy.INSTANCE);
        }
        // this test assumes all docs are added to new segments, for which we assert the timestamp intervals
        // merging falsifies this test assumption, because it creates a new segment from previous ones
        indexWriterConfig.setMergePolicy(NoMergePolicy.INSTANCE);
        if (useCFS) {
            indexWriterConfig.getMergePolicy().setMaxCFSSegmentSizeMB(Double.POSITIVE_INFINITY);
            indexWriterConfig.getMergePolicy().setNoCFSRatio(1.0D);
        } else {
            indexWriterConfig.getMergePolicy().setMaxCFSSegmentSizeMB(0.0D);
            indexWriterConfig.getMergePolicy().setNoCFSRatio(0.0D);
        }
        indexWriterConfig.setSoftDeletesField(Lucene.SOFT_DELETES_FIELD);
        return indexWriterConfig;
    }

    private void assertTimestampRange(
        IndexCommit previousIndexCommit,
        IndexCommit currentIndexCommit,
        DateFieldMapper.DateFieldType timestampFieldType,
        long minTimestamp,
        long maxTimestamp,
        boolean useCFS
    ) throws IOException {
        var subsetSegmentNames = Lucene.additionalFileNames(previousIndexCommit, currentIndexCommit)
            .stream()
            .filter(luceneFileName -> Objects.equals(LuceneFilesExtensions.fromFile(luceneFileName), LuceneFilesExtensions.SI))
            .map(IndexFileNames::stripExtension)
            .collect(Collectors.toUnmodifiableSet());
        var timestampFieldValueRange = IndexEngine.readLuceneSegmentsMetadata(currentIndexCommit, subsetSegmentNames, timestampFieldType)
            .timestampFieldValueRange();
        if (subsetSegmentNames.isEmpty()) {
            assertNull(timestampFieldValueRange);
        } else {
            assertNotNull(timestampFieldValueRange);
            assertThat(timestampFieldValueRange.minMillis(), equalTo(minTimestamp));
            assertThat(timestampFieldValueRange.maxMillis(), equalTo(maxTimestamp));
            // this only covers test correctness
            assertCFSSegments(currentIndexCommit, useCFS);
        }
    }

    private @Nullable TimestampFieldValueRange readTimestampFieldValueRangeAcrossAdditionalSegments(
        StatelessCommitRef reference,
        MappingLookup mappingLookup
    ) throws IOException {
        assert Thread.holdsLock(this) == false : "This method does file IO so better avoid holding locks";
        var additionalSegmentNames = reference.getAdditionalFiles()
            .stream()
            .filter(luceneFileName -> Objects.equals(LuceneFilesExtensions.fromFile(luceneFileName), LuceneFilesExtensions.SI))
            .map(IndexFileNames::stripExtension)
            .collect(Collectors.toUnmodifiableSet());
        return IndexEngine.readLuceneSegmentsMetadata(
            reference.getIndexCommit(),
            additionalSegmentNames,
            mappingLookup.getTimestampFieldType()
        ).timestampFieldValueRange();
    }

    private void assertCFSSegments(IndexCommit indexCommit, boolean usesCFS) throws IOException {
        final var segmentInfos = SegmentInfos.readCommit(indexCommit.getDirectory(), indexCommit.getSegmentsFileName());
        for (var segmentCommitInfo : segmentInfos) {
            assertThat(segmentCommitInfo.info.getUseCompoundFile(), equalTo(usesCFS));
        }
    }
}
