/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.apache.lucene.document.LongPoint;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TopFieldCollectorManager;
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
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Abstract class that provides a snapshot mechanism to retrieve operations from a live Lucene index
 * within a specified range of sequence numbers. Subclasses are expected to define the
 * method to fetch the next batch of operations.
 */
public abstract class SearchBasedChangesSnapshot implements Translog.Snapshot, Closeable {
    public static final int DEFAULT_BATCH_SIZE = 1024;

    /**
     * Each scan of the index collects this many batches worth of sequence numbers. A scan reads a
     * large part of a segment when the index sort is unrelated to {@code _seq_no}, so fewer and
     * larger scans cost less than many small ones.
     */
    private static final int SCAN_WINDOW_FACTOR = 8;
    private static final long NO_SEQ_NO = -1L;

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
    private long lastSeenSeqNo;

    private final long maxSeqNoToScan;
    private final long scanWindowSize;
    private long nextWindowStart;
    private boolean windowsExhausted;
    private SeqNoBatchCollector.SeqNoBatch scanWindow;
    private int scanWindowPosition;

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

        this.scanWindowSize = (long) this.searchBatchSize * SCAN_WINDOW_FACTOR;
        this.nextWindowStart = fromSeqNo;
        this.maxSeqNoToScan = Math.min(toSeqNo, maxIndexedSeqNo(indexSearcher));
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
     * Retrieves the next batch of at most {@code searchBatchSize} documents, ordered by sequence
     * number and then by doc id. Documents with the same sequence number can be split across two
     * batches, so callers must skip repeated sequence numbers.
     *
     * @return the next batch, which is empty when there are no more documents in the requested
     *         range.
     */
    protected SeqNoBatchCollector.SeqNoBatch nextBatch() throws IOException {
        if (scanWindow == null || scanWindowPosition == scanWindow.size()) {
            scanWindow = scanNextWindow();
            scanWindowPosition = 0;
        }
        int length = Math.min(searchBatchSize, scanWindow.size() - scanWindowPosition);
        SeqNoBatchCollector.SeqNoBatch batch = scanWindow.slice(scanWindowPosition, length);
        scanWindowPosition += length;
        return batch;
    }

    /**
     * Retrieves the next whole window of documents, ordered by sequence number and then by doc id.
     * A window holds every copy of the sequence numbers it covers, so repeated sequence numbers
     * are never split across two windows. A snapshot must use either this method or
     * {@link #nextBatch()}, not both.
     *
     * @return the next window, which is empty when there are no more documents in the requested
     *         range.
     */
    protected SeqNoBatchCollector.SeqNoBatch nextWindow() throws IOException {
        assert scanWindow == null : "nextWindow() must not be mixed with nextBatch()";
        return scanNextWindow();
    }

    /**
     * Collects all documents in the next tight range of sequence numbers, ordered by sequence
     * number and then by doc id. When a range holds no documents, because of a gap in the history,
     * the scan jumps to the next sequence number that exists instead of stepping through the gap.
     */
    private SeqNoBatchCollector.SeqNoBatch scanNextWindow() throws IOException {
        while (windowsExhausted == false && nextWindowStart <= maxSeqNoToScan) {
            long windowEnd = maxSeqNoToScan - nextWindowStart < scanWindowSize ? maxSeqNoToScan : nextWindowStart + scanWindowSize - 1;
            Query rangeQuery = rangeQuery(indexSettings, nextWindowStart, windowEnd);
            SeqNoBatchCollector.SeqNoBatch window = indexSearcher.search(rangeQuery, SeqNoBatchCollector.manager());
            windowsExhausted = windowEnd >= maxSeqNoToScan;
            nextWindowStart = windowEnd + 1;
            if (window.size() > 0) {
                return window;
            }
            if (windowsExhausted) {
                break;
            }
            long nextSeqNo = firstSeqNoFrom(nextWindowStart);
            if (nextSeqNo == NO_SEQ_NO) {
                windowsExhausted = true;
            } else {
                nextWindowStart = nextSeqNo;
            }
        }
        return SeqNoBatchCollector.SeqNoBatch.EMPTY;
    }

    /**
     * Finds the smallest {@code _seq_no} in {@code [fromSeqNo, maxSeqNoToScan]} with one sorted
     * search for a single document. It costs one pass over the index, however large the gap is,
     * and it also ends the scan when the index has no upper bound for {@code _seq_no}.
     *
     * @return the sequence number, or {@link #NO_SEQ_NO} when the range holds no documents
     */
    private long firstSeqNoFrom(long fromSeqNo) throws IOException {
        Sort bySeqNo = new Sort(new SortField(SeqNoFieldMapper.NAME, SortField.Type.LONG));
        TopFieldCollectorManager first = new TopFieldCollectorManager(bySeqNo, 1, null, 0);
        TopDocs hits = indexSearcher.search(rangeQuery(indexSettings, fromSeqNo, maxSeqNoToScan), first);
        if (hits.scoreDocs.length == 0) {
            return NO_SEQ_NO;
        }
        return (Long) ((FieldDoc) hits.scoreDocs[0]).fields[0];
    }

    /**
     * The largest {@code _seq_no} in the index, which bounds how far windows must be scanned.
     * Falls back to {@link Long#MAX_VALUE} when the index has no statistics for the field, and then
     * the scan ends when a search finds no more documents.
     * An index with no sequence numbers returns {@code -1}.
     */
    private static long maxIndexedSeqNo(IndexSearcher searcher) throws IOException {
        long max = -1;
        for (LeafReaderContext leaf : searcher.getLeafContexts()) {
            LeafReader reader = leaf.reader();
            DocValuesSkipper skipper = reader.getDocValuesSkipper(SeqNoFieldMapper.NAME);
            if (skipper != null) {
                if (skipper.docCount() > 0) {
                    max = Math.max(max, skipper.maxValue());
                }
                continue;
            }
            PointValues points = reader.getPointValues(SeqNoFieldMapper.NAME);
            if (points != null) {
                if (points.size() > 0) {
                    max = Math.max(max, LongPoint.decodeDimension(points.getMaxPackedValue(), 0));
                }
                continue;
            }
            return Long.MAX_VALUE;
        }
        return max;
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
