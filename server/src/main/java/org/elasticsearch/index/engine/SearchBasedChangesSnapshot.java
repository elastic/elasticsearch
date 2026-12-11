/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.CollectionTerminatedException;
import org.apache.lucene.search.Collector;
import org.apache.lucene.search.CollectorManager;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TopFieldCollectorManager;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.util.ArrayUtil;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.InferenceMetadataFieldsMapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.index.mapper.SyntheticIdField;
import org.elasticsearch.index.mapper.ValueFetcher;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.search.lookup.Source;

import java.io.Closeable;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Abstract class that provides a snapshot mechanism to retrieve operations from a live Lucene index
 * within a specified range of sequence numbers. Subclasses are expected to define the
 * method to fetch the next batch of operations.
 */
public abstract class SearchBasedChangesSnapshot implements Translog.Snapshot, Closeable {
    public static final int DEFAULT_BATCH_SIZE = 1024;

    /** Number of batches covered by one sequence number window. */
    private static final int WINDOW_BATCHES = 64;

    private final IndexSettings indexSettings;
    private final IndexSearcher indexSearcher;
    private final ValueFetcher sourceMetadataFetcher;
    private final Closeable onClose;

    protected final long fromSeqNo, toSeqNo;
    protected final boolean requiredFullRange;
    protected final int searchBatchSize;
    protected final boolean columnarId;

    private final boolean accessStats;
    private final int totalHits;
    private final long windowSize;
    private long nextWindowStart;
    private boolean windowsExhausted;
    // Sorted window entries: (seqNo - windowStart) << 32 | global doc id.
    private long[] window = new long[0];
    private long windowBase;
    private int windowPos;
    private long lastSeenSeqNo;

    /**
     * Constructs a new snapshot for fetching changes within a sequence number range.
     *
     * @param engineSearcher       Engine searcher instance.
     * @param searchBatchSize      Number of documents to retrieve per batch.
     * @param fromSeqNo            Starting sequence number.
     * @param toSeqNo              Ending sequence number.
     * @param requiredFullRange    Whether the full range is required.
     * @param accessStats          If true, enable access statistics for counting total operations.
     */
    @SuppressWarnings("this-escape")
    protected SearchBasedChangesSnapshot(
        MapperService mapperService,
        Engine.Searcher engineSearcher,
        int searchBatchSize,
        long fromSeqNo,
        long toSeqNo,
        boolean requiredFullRange,
        boolean accessStats
    ) throws IOException {

        if (fromSeqNo < 0 || toSeqNo < 0 || fromSeqNo > toSeqNo) {
            throw new IllegalArgumentException("Invalid range; from_seqno [" + fromSeqNo + "], to_seqno [" + toSeqNo + "]");
        }
        if (searchBatchSize <= 0) {
            throw new IllegalArgumentException("Search_batch_size must be positive [" + searchBatchSize + "]");
        }

        final AtomicBoolean closed = new AtomicBoolean();
        this.onClose = () -> {
            if (closed.compareAndSet(false, true)) {
                IOUtils.close(engineSearcher);
            }
        };

        this.indexSettings = mapperService.getIndexSettings();
        this.fromSeqNo = fromSeqNo;
        this.toSeqNo = toSeqNo;
        this.lastSeenSeqNo = fromSeqNo - 1;
        this.requiredFullRange = requiredFullRange;
        this.indexSearcher = newIndexSearcher(engineSearcher);
        this.indexSearcher.setQueryCache(null);

        long requestingSize = (toSeqNo - fromSeqNo == Long.MAX_VALUE) ? Long.MAX_VALUE : (toSeqNo - fromSeqNo + 1L);
        this.searchBatchSize = (int) Math.min(requestingSize, searchBatchSize);
        // offsets within a window must fit in 32 bits
        this.windowSize = Math.min((long) searchBatchSize * WINDOW_BATCHES, Integer.MAX_VALUE);
        this.nextWindowStart = fromSeqNo;

        this.accessStats = accessStats;
        this.totalHits = accessStats ? indexSearcher.count(rangeQuery(indexSettings, fromSeqNo, toSeqNo)) : -1;
        this.sourceMetadataFetcher = createSourceMetadataValueFetcher(mapperService, indexSearcher);
        this.columnarId = determineIdIsColumnar(indexSearcher, mapperService);
    }

    /**
     * Determines if the "_id" field in an index is stored in columnar fashion.
     * <ul>
     *     <li>If fieldsinfo indicates that _id is stored as binary doc values, then it is columnar.</li>
     *     <li>If index is empty or no _id field info can be retrieved, then mapper service determines whether id is columnar</li>
     * </ul>
     * The reason why fields info is checked, is because a restore can wipe all index settings,
     * and the mapper service can't indicate whether id is stored in columnar fashion.
     * @return {@code true} if the "_id" field is stored in a columnar fashion; {@code false} otherwise.
     */
    private static boolean determineIdIsColumnar(IndexSearcher indexSearcher, MapperService mapperService) {
        if (indexSearcher.getLeafContexts().isEmpty()) {
            return mapperService.isUseColumnarId();
        }
        FieldInfos fieldInfos = FieldInfos.getMergedFieldInfos(indexSearcher.getIndexReader());
        FieldInfo idFieldInfo = fieldInfos.fieldInfo("_id");
        if (idFieldInfo == null) {
            // noop tombstone documents don't have an _id field.
            return mapperService.isUseColumnarId();
        }
        if (idFieldInfo.getDocValuesType() == DocValuesType.BINARY) {
            // SyntheticIdField (TSDB) also stores _id as BINARY doc values, but its id is materialized at read time via
            // TSDBSyntheticIdStoredFieldsReader. In that case the id mode isn't columnar, and we can determine this from the attributes:
            return SyntheticIdField.hasSyntheticIdAttributes(idFieldInfo.attributes()) == false;
        } else {
            return false;
        }
    }

    private ValueFetcher createSourceMetadataValueFetcher(MapperService mapperService, IndexSearcher searcher) {
        if (mapperService.mappingLookup().inferenceFields().isEmpty()) {
            return null;
        }
        var mapper = (InferenceMetadataFieldsMapper) mapperService.mappingLookup()
            .getMapping()
            .getMetadataMapperByName(InferenceMetadataFieldsMapper.NAME);
        return mapper != null
            ? mapper.fieldType().valueFetcher(mapperService.mappingLookup(), mapperService.getBitSetProducer(), searcher)
            : null;
    }

    /**
     * Abstract method for retrieving the next operation. Should be implemented by subclasses.
     *
     * @return The next Translog.Operation in the snapshot.
     * @throws IOException If an I/O error occurs.
     */
    protected abstract Translog.Operation nextOperation() throws IOException;

    /**
     * Returns the list of index leaf reader contexts.
     *
     * @return List of LeafReaderContext.
     */
    public List<LeafReaderContext> leaves() {
        return indexSearcher.getIndexReader().leaves();
    }

    @Override
    public int totalOperations() {
        if (accessStats == false) {
            throw new IllegalStateException("Access stats of a snapshot created with [access_stats] is false");
        }
        return totalHits;
    }

    @Override
    public final Translog.Operation next() throws IOException {
        Translog.Operation op = nextOperation();
        if (requiredFullRange) {
            verifyRange(op);
        }
        if (op != null) {
            assert fromSeqNo <= op.seqNo() && op.seqNo() <= toSeqNo && lastSeenSeqNo < op.seqNo()
                : "Unexpected operation; last_seen_seqno ["
                    + lastSeenSeqNo
                    + "], from_seqno ["
                    + fromSeqNo
                    + "], to_seqno ["
                    + toSeqNo
                    + "], op ["
                    + op
                    + "]";
            lastSeenSeqNo = op.seqNo();
        }
        return op;
    }

    @Override
    public void close() throws IOException {
        onClose.close();
    }

    /**
     * Retrieves the next batch of documents, ordered by sequence number (ties by doc id).
     * <p>
     * Documents are collected one sequence number window at a time: a window costs one scan, and then serves many batches.
     * With doc values only {@code _seq_no} and an index sort that is not on {@code _seq_no}, every scan reads almost
     * the whole shard, so the window size sets the number of scans.
     *
     * @return TopDocs instance containing the documents in the current batch.
     */
    protected TopDocs nextTopDocs() throws IOException {
        while (windowPos == window.length && windowsExhausted == false) {
            loadNextWindow();
        }
        int count = Math.min(searchBatchSize, window.length - windowPos);
        FieldDoc[] docs = new FieldDoc[count];
        for (int i = 0; i < count; i++) {
            long entry = window[windowPos++];
            long seqNo = windowBase + (entry >>> 32);
            FieldDoc doc = new FieldDoc((int) entry, Float.NaN, new Object[] { seqNo });
            doc.shardIndex = i;
            docs[i] = doc;
        }
        return new TopDocs(new TotalHits(count, TotalHits.Relation.EQUAL_TO), docs);
    }

    private void loadNextWindow() throws IOException {
        long from = nextWindowStart;
        long to = toSeqNo - from < windowSize ? toSeqNo : from + windowSize - 1;
        WindowCollectorManager collectorManager = new WindowCollectorManager(from);
        long[] entries = indexSearcher.search(rangeQuery(indexSettings, from, to), collectorManager);
        Arrays.sort(entries);
        window = entries;
        windowBase = from;
        windowPos = 0;
        if (to == toSeqNo) {
            windowsExhausted = true;
        } else if (entries.length == 0) {
            // History may have gaps (for example when toSeqNo is Long.MAX_VALUE): jump to the next sequence number that exists.
            Long next = nextSeqNoAtOrAfter(to + 1);
            if (next == null) {
                windowsExhausted = true;
            } else {
                nextWindowStart = next;
            }
        } else {
            nextWindowStart = to + 1;
        }
    }

    private Long nextSeqNoAtOrAfter(long seqNo) throws IOException {
        Query query = rangeQuery(indexSettings, seqNo, toSeqNo);
        Sort sort = new Sort(new SortField(SeqNoFieldMapper.NAME, SortField.Type.LONG));
        TopDocs results = indexSearcher.search(query, new TopFieldCollectorManager(sort, 1, null, 0));
        return results.scoreDocs.length == 0 ? null : (Long) ((FieldDoc) results.scoreDocs[0]).fields[0];
    }

    /**
     * Collects {@code (seqNo - windowStart) << 32 | docId} for every matching document.
     */
    private static final class WindowCollectorManager implements CollectorManager<WindowCollector, long[]> {
        private final long windowStart;

        WindowCollectorManager(long windowStart) {
            this.windowStart = windowStart;
        }

        @Override
        public WindowCollector newCollector() {
            return new WindowCollector(windowStart);
        }

        @Override
        public long[] reduce(Collection<WindowCollector> collectors) {
            int total = 0;
            for (WindowCollector collector : collectors) {
                total += collector.size;
            }
            long[] result = new long[total];
            int offset = 0;
            for (WindowCollector collector : collectors) {
                System.arraycopy(collector.entries, 0, result, offset, collector.size);
                offset += collector.size;
            }
            return result;
        }
    }

    private static final class WindowCollector implements Collector {
        private final long windowStart;
        private long[] entries = new long[1024];
        private int size;

        WindowCollector(long windowStart) {
            this.windowStart = windowStart;
        }

        @Override
        public ScoreMode scoreMode() {
            return ScoreMode.COMPLETE_NO_SCORES;
        }

        @Override
        public LeafCollector getLeafCollector(LeafReaderContext context) throws IOException {
            NumericDocValues seqNos = context.reader().getNumericDocValues(SeqNoFieldMapper.NAME);
            if (seqNos == null) {
                throw new CollectionTerminatedException();
            }
            int docBase = context.docBase;
            return new LeafCollector() {
                @Override
                public void setScorer(Scorable scorer) {}

                @Override
                public void collect(int doc) throws IOException {
                    boolean hasSeqNo = seqNos.advanceExact(doc);
                    assert hasSeqNo : "matching document without [" + SeqNoFieldMapper.NAME + "]";
                    if (size == entries.length) {
                        entries = ArrayUtil.grow(entries, size + 1);
                    }
                    entries[size++] = ((seqNos.longValue() - windowStart) << 32) | (docBase + doc);
                }
            };
        }
    }

    /**
     * Sets the reader context to enable reading synthetic fields that were removed from the {@code _source}.
     * This method sets up the {@code sourceMetadataFetcher} with the provided {@link LeafReaderContext},
     * ensuring it is ready to fetch metadata for subsequent operations.
     *
     * <p>Note: This method should be called before {@link #addSyntheticFields(Source, int)} at the start of every leaf
     * to ensure the metadata fetcher is properly initialized.</p>
     */
    protected void setNextSyntheticFieldsReader(LeafReaderContext context) throws IOException {
        if (sourceMetadataFetcher != null) {
            sourceMetadataFetcher.setNextReader(context);
        }
    }

    /**
     * Creates a new {@link Source} object by combining the provided {@code originalSource}
     * with additional synthetic fields. If the {@code sourceMetadataFetcher} is null or no metadata
     * fields are fetched, the original source is returned unchanged.
     *
     * @param originalSource the original source
     * @param segmentDocID the document ID used to fetch metadata fields
     * @return a new {@link Source} instance containing the original data and additional metadata,
     *         or the original source if no metadata is added
     * @throws IOException if an error occurs while fetching synthetic values
     */
    protected Source addSyntheticFields(Source originalSource, int segmentDocID) throws IOException {
        if (sourceMetadataFetcher == null) {
            return originalSource;
        }
        List<Object> values = sourceMetadataFetcher.fetchValues(originalSource, segmentDocID, List.of());
        if (values.isEmpty()) {
            return originalSource;
        }
        return originalSource.withMutations(map -> map.put(InferenceMetadataFieldsMapper.NAME, values.get(0)));
    }

    static IndexSearcher newIndexSearcher(Engine.Searcher engineSearcher) throws IOException {
        return new IndexSearcher(Lucene.wrapAllDocsLive(engineSearcher.getDirectoryReader()));
    }

    static Query rangeQuery(IndexSettings indexSettings, long fromSeqNo, long toSeqNo) {
        Query seqNoQuery = SeqNoFieldMapper.rangeQueryForSeqNo(indexSettings.seqNoIndexOptions(), fromSeqNo, toSeqNo);
        return new BooleanQuery.Builder().add(seqNoQuery, BooleanClause.Occur.MUST)
            .add(Queries.newNonNestedFilter(indexSettings.getIndexVersionCreated()), BooleanClause.Occur.MUST)
            .build();
    }

    private void verifyRange(Translog.Operation op) {
        if (op == null && lastSeenSeqNo < toSeqNo) {
            throw new MissingHistoryOperationsException(
                "Not all operations between from_seqno ["
                    + fromSeqNo
                    + "] "
                    + "and to_seqno ["
                    + toSeqNo
                    + "] found; prematurely terminated last_seen_seqno ["
                    + lastSeenSeqNo
                    + "]"
            );
        } else if (op != null && op.seqNo() != lastSeenSeqNo + 1) {
            throw new MissingHistoryOperationsException(
                "Not all operations between from_seqno ["
                    + fromSeqNo
                    + "] "
                    + "and to_seqno ["
                    + toSeqNo
                    + "] found; expected seqno ["
                    + lastSeenSeqNo
                    + 1
                    + "]; found ["
                    + op
                    + "]"
            );
        }
    }

    protected static boolean assertDocSoftDeleted(LeafReader leafReader, int segmentDocId) throws IOException {
        NumericDocValues docValues = leafReader.getNumericDocValues(Lucene.SOFT_DELETES_FIELD);
        if (docValues == null || docValues.advanceExact(segmentDocId) == false) {
            throw new IllegalStateException("DocValues for field [" + Lucene.SOFT_DELETES_FIELD + "] is not found");
        }
        return docValues.longValue() == 1;
    }
}
