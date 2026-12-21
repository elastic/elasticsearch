/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import com.carrotsearch.hppc.IntArrayList;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedDocValues;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.codec.CodecService;
import org.elasticsearch.index.fieldvisitor.LeafStoredFieldLoader;
import org.elasticsearch.index.fieldvisitor.StoredFieldLoader;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.RoutingFieldMapper;
import org.elasticsearch.index.mapper.SourceFieldMetrics;
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.translog.Translog;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Deque;
import java.util.LinkedList;
import java.util.List;
import java.util.Set;

/**
 * A {@link SearchBasedChangesSnapshot} that utilizes a synthetic field loader to rebuild the recovery source.
 * This snapshot is activated when {@link IndexSettings#RECOVERY_USE_SYNTHETIC_SOURCE_SETTING}
 * is enabled on the underlying index.
 *
 * The {@code maxMemorySizeInBytes} parameter limits the total size of uncompressed _sources
 * loaded into memory during batch retrieval.
 */
public final class LuceneSyntheticSourceChangesSnapshot extends SearchBasedChangesSnapshot {
    // a record, its slot in the array and in the queue of pending documents
    private static final long ESTIMATED_RECORD_BYTES = 96;

    private final long maxMemorySizeInBytes;
    private final ReadAheadBudget readAheadBudget;
    private final StoredFieldLoader storedFieldLoader;
    private final SourceLoader sourceLoader;

    private final boolean routingDocValues;
    private int skippedOperations;
    private long lastSeenSeqNo;

    private record SearchRecord(
        int index,
        int docID,
        boolean isTombstone,
        long seqNo,
        long primaryTerm,
        long version,
        long size,
        PreloadedStoredFields preloadedFields
    ) {
        SearchRecord withIndex(int newIndex) {
            return new SearchRecord(newIndex, docID, isTombstone, seqNo, primaryTerm, version, size, preloadedFields);
        }

        boolean hasRecoverySourceSize() {
            return size != -1;
        }
    }

    private final Deque<SearchRecord> pendingDocs = new LinkedList<>();
    private final Deque<Translog.Operation> operationQueue = new LinkedList<>();

    public LuceneSyntheticSourceChangesSnapshot(
        MapperService mapperService,
        Engine.Searcher engineSearcher,
        int searchBatchSize,
        long maxMemorySizeInBytes,
        long fromSeqNo,
        long toSeqNo,
        boolean requiredFullRange,
        boolean accessStats,
        long maxPreloadedSourceBytes,
        CircuitBreaker breaker
    ) throws IOException {
        super(mapperService, engineSearcher, searchBatchSize, fromSeqNo, toSeqNo, requiredFullRange, accessStats);
        // a MapperService#updateMapping(...) of empty index may not have been invoked and then mappingLookup is empty
        assert engineSearcher.getDirectoryReader().maxDoc() == 0
            || mapperService.mappingLookup().isSourceSynthetic()
            || mapperService.mappingLookup().isSourceColumnarStored()
            : "either an empty index or synthetic/columnar_stored source must be enabled for proper functionality.";
        // ensure we can buffer at least one document
        this.maxMemorySizeInBytes = maxMemorySizeInBytes > 0 ? maxMemorySizeInBytes : 1;
        this.readAheadBudget = new ReadAheadBudget(maxPreloadedSourceBytes, breaker);
        this.sourceLoader = mapperService.mappingLookup().newSourceLoader(null, SourceFieldMetrics.NOOP, null);
        Set<String> storedFields = sourceLoader.requiredStoredFields();
        String defaultCodec = EngineConfig.INDEX_CODEC_SETTING.get(mapperService.getIndexSettings().getSettings());
        // zstd best compression stores upto 2048 docs in a block, so it is likely that in this case docs are co-located in same block:
        boolean forceSequentialReader = CodecService.BEST_COMPRESSION_CODEC.equals(defaultCodec);
        this.storedFieldLoader = StoredFieldLoader.create(false, storedFields, forceSequentialReader);
        RoutingFieldMapper routingMapper = (RoutingFieldMapper) mapperService.mappingLookup().getMapper(RoutingFieldMapper.NAME);
        this.routingDocValues = routingMapper != null && routingMapper.docValues();
        this.lastSeenSeqNo = fromSeqNo - 1;
    }

    @Override
    public void close() throws IOException {
        try {
            pendingDocs.clear();
            readAheadBudget.release();
        } finally {
            super.close();
        }
    }

    @Override
    public int skippedOperations() {
        return skippedOperations;
    }

    @Override
    protected Translog.Operation nextOperation() throws IOException {
        while (true) {
            if (operationQueue.isEmpty()) {
                loadNextBatch();
            }
            if (operationQueue.isEmpty()) {
                return null;
            }
            var op = operationQueue.pollFirst();
            if (op.seqNo() == lastSeenSeqNo) {
                skippedOperations++;
                continue;
            }
            lastSeenSeqNo = op.seqNo();
            return op;
        }
    }

    private void loadNextBatch() throws IOException {
        if (pendingDocs.isEmpty()) {
            readAheadBudget.releaseReadAhead();
            SeqNoBatchCollector.SeqNoBatch window = nextWindow();
            if (window.size() == 0) {
                return;
            }
            pendingDocs.addAll(Arrays.asList(transformWindowToRecords(window)));
        }
        // a group of documents never spans two windows, so that the stored fields that were read
        // ahead for a window are released as soon as the window is done
        List<SearchRecord> documentsToLoad = new ArrayList<>();
        long accumulatedSize = 0;
        while (accumulatedSize < maxMemorySizeInBytes && pendingDocs.isEmpty() == false) {
            SearchRecord document = pendingDocs.pollFirst();
            documentsToLoad.add(document.withIndex(documentsToLoad.size()));
            accumulatedSize += document.size();
        }

        for (var op : loadDocuments(documentsToLoad)) {
            if (op == null) {
                skippedOperations++;
                continue;
            }
            operationQueue.add(op);
        }
    }

    // Reads the doc values of every document of the window in doc ID order. Documents are
    // scattered when the index sort is unrelated to the sequence numbers, so the stored fields are
    // read in the same pass, up to a fixed budget, to amortize decompression of store field blocks
    private SearchRecord[] transformWindowToRecords(SeqNoBatchCollector.SeqNoBatch window) throws IOException {
        readAheadBudget.reserveWindow(window.size() * ESTIMATED_RECORD_BYTES);
        int[] positionsInDocOrder = window.positionsInDocOrder();
        SearchRecord[] documentRecords = new SearchRecord[window.size()];
        boolean preloadStoredFields = readAheadBudget.isEnabled() && window.hasConsecutiveDocs() == false;
        CombinedDocValues combinedDocValues = null;
        LeafStoredFieldLoader leafFieldLoader = null;
        int docBase = -1;
        int maxDoc = 0;
        int readerIndex = 0;
        LeafReaderContext leafReaderContext = null;

        for (int i = 0; i < positionsInDocOrder.length; i++) {
            int position = positionsInDocOrder[i];
            int docID = window.doc(position);
            if (docID >= docBase + maxDoc) {
                do {
                    leafReaderContext = leaves().get(readerIndex++);
                    docBase = leafReaderContext.docBase;
                    maxDoc = leafReaderContext.reader().maxDoc();
                } while (docID >= docBase + maxDoc);
                combinedDocValues = new CombinedDocValues(leafReaderContext.reader());
                leafFieldLoader = null;
            }
            int segmentDocID = docID - docBase;
            var primaryTerm = combinedDocValues.docPrimaryTerm(segmentDocID);
            assert primaryTerm > 0 : "nested child document must be excluded";
            PreloadedStoredFields preloaded = null;
            if (preloadStoredFields) {
                if (leafFieldLoader == null) {
                    leafFieldLoader = storedFieldLoader.getLoader(
                        leafReaderContext,
                        segmentDocIdsOfLeaf(window, positionsInDocOrder, i, docBase + maxDoc, docBase)
                    );
                }
                leafFieldLoader.advanceTo(segmentDocID);
                preloaded = PreloadedStoredFields.copyOf(leafFieldLoader);
                if (readAheadBudget.tryReserve(preloaded.estimatedBytes()) == false) {
                    preloaded = null;
                    preloadStoredFields = false;
                }
            }
            documentRecords[position] = new SearchRecord(
                position,
                docID,
                combinedDocValues.isTombstone(segmentDocID),
                window.seqNo(position),
                primaryTerm,
                combinedDocValues.docVersion(segmentDocID),
                combinedDocValues.recoverySourceSize(segmentDocID),
                preloaded
            );
        }
        return documentRecords;
    }

    // the segment doc IDs of the documents of the window from index {@code from} to the end of the
    // leaf
    private static int[] segmentDocIdsOfLeaf(
        SeqNoBatchCollector.SeqNoBatch window,
        int[] positionsInDocOrder,
        int from,
        int leafEnd,
        int docBase
    ) {
        int to = from;
        while (to < positionsInDocOrder.length && window.doc(positionsInDocOrder[to]) < leafEnd) {
            to++;
        }
        int[] segmentDocIds = new int[to - from];
        for (int j = from; j < to; j++) {
            segmentDocIds[j - from] = window.doc(positionsInDocOrder[j]) - docBase;
        }
        return segmentDocIds;
    }

    private Translog.Operation[] loadDocuments(List<SearchRecord> documentRecords) throws IOException {
        documentRecords.sort(Comparator.comparingInt(doc -> doc.docID()));
        Translog.Operation[] operations = new Translog.Operation[documentRecords.size()];

        int docBase = -1;
        int maxDoc = 0;
        int readerIndex = 0;
        LeafReaderContext leafReaderContext = null;
        LeafStoredFieldLoader leafFieldLoader = null;
        int[] leafDocIds = null;
        SourceLoader.Leaf leafSourceLoader = null;
        SortedDocValues leafRoutingDocValues = null;
        BinaryDocValues leafIdDocValues = null;
        for (int i = 0; i < documentRecords.size(); i++) {
            SearchRecord docRecord = documentRecords.get(i);
            if (docRecord.docID() >= docBase + maxDoc) {
                do {
                    leafReaderContext = leaves().get(readerIndex++);
                    docBase = leafReaderContext.docBase;
                    maxDoc = leafReaderContext.reader().maxDoc();
                } while (docRecord.docID() >= docBase + maxDoc);

                // TODO: instead of building an array, consider just checking whether doc ids are dense.
                // Note, field loaders then would lose the ability to optionally eagerly loading values.
                IntArrayList nextDocIds = new IntArrayList();
                for (int j = i; j < documentRecords.size(); j++) {
                    var record = documentRecords.get(j);
                    if (record.isTombstone()) {
                        continue;
                    }
                    if (record.hasRecoverySourceSize() == false) {
                        assert requiredFullRange == false : "source not found for seqno=" + record.seqNo();
                        continue;
                    }
                    int docID = record.docID();
                    if (docID >= docBase + maxDoc) {
                        break;
                    }
                    int segmentDocID = docID - docBase;
                    nextDocIds.add(segmentDocID);
                }

                // This computed doc ids arrays is used by stored field loader as a heuristic to determine whether to use a sequential
                // stored field reader (which bulk loads stored fields and avoids decompressing the same blocks multiple times). For
                // source loader, it is also used as a heuristic for bulk reading doc values (E.g. SingletonDocValuesLoader).
                leafDocIds = nextDocIds.toArray();
                // created if the stored fields for this document have not been preloaded
                leafFieldLoader = null;
                leafSourceLoader = sourceLoader.leaf(leafReaderContext, leafDocIds);
                if (routingDocValues) {
                    leafRoutingDocValues = leafReaderContext.reader().getSortedDocValues(RoutingFieldMapper.NAME);
                }
                if (columnarId) {
                    leafIdDocValues = DocValues.getBinary(leafReaderContext.reader(), IdFieldMapper.NAME);
                }
                setNextSyntheticFieldsReader(leafReaderContext);
            }
            int segmentDocID = docRecord.docID() - docBase;
            LeafStoredFieldLoader fieldLoader = docRecord.preloadedFields();
            if (fieldLoader == null) {
                if (leafFieldLoader == null) {
                    leafFieldLoader = storedFieldLoader.getLoader(leafReaderContext, leafDocIds);
                }
                leafFieldLoader.advanceTo(segmentDocID);
                fieldLoader = leafFieldLoader;
            }
            operations[docRecord.index()] = createOperation(
                docRecord,
                fieldLoader,
                leafSourceLoader,
                leafRoutingDocValues,
                leafIdDocValues,
                segmentDocID,
                leafReaderContext
            );
        }
        return operations;
    }

    private Translog.Operation createOperation(
        SearchRecord docRecord,
        LeafStoredFieldLoader fieldLoader,
        SourceLoader.Leaf sourceLoader,
        SortedDocValues routingDocValues,
        BinaryDocValues leafIdDocValues,
        int segmentDocID,
        LeafReaderContext context
    ) throws IOException {
        String id;
        if (columnarId) {
            assert fieldLoader.id() == null : "id shouldn't exist in stored fields if id mode is columnar";
            if (leafIdDocValues.advanceExact(segmentDocID)) {
                id = Uid.decodeId(leafIdDocValues.binaryValue());
            } else {
                id = null;
            }
        } else {
            assert leafIdDocValues == null : "id shouldn't exist in doc values if id mode is document";
            id = fieldLoader.id();
        }
        if (docRecord.isTombstone() && id == null) {
            assert docRecord.version() == 1L : "Noop tombstone should have version 1L; actual version [" + docRecord.version() + "]";
            assert assertDocSoftDeleted(context.reader(), segmentDocID) : "Noop but soft_deletes field is not set [" + docRecord + "]";
            return new Translog.NoOp(docRecord.seqNo(), docRecord.primaryTerm(), "null");
        } else if (docRecord.isTombstone()) {
            assert assertDocSoftDeleted(context.reader(), segmentDocID) : "Delete op but soft_deletes field is not set [" + docRecord + "]";
            return new Translog.Delete(id, docRecord.seqNo(), docRecord.primaryTerm(), docRecord.version());
        } else {
            if (docRecord.hasRecoverySourceSize() == false) {
                // TODO: Callers should ask for the range that source should be retained. Thus we should always
                // check for the existence source once we make peer-recovery to send ops after the local checkpoint.
                if (requiredFullRange) {
                    throw new MissingHistoryOperationsException(
                        "source not found for seqno=" + docRecord.seqNo() + " from_seqno=" + fromSeqNo + " to_seqno=" + toSeqNo
                    );
                } else {
                    skippedOperations++;
                    return null;
                }
            }
            var source = addSyntheticFields(sourceLoader.source(fieldLoader, segmentDocID), segmentDocID);
            String routing = fieldLoader.routing();
            if (routing == null && routingDocValues != null) {
                routing = readRoutingFromDocValues(routingDocValues, segmentDocID);
            }
            return new Translog.Index(
                id,
                docRecord.seqNo(),
                docRecord.primaryTerm(),
                docRecord.version(),
                source != null ? source.internalSourceRef() : null,
                routing,
                -1 // autogenerated timestamp
            );
        }
    }

    private static String readRoutingFromDocValues(SortedDocValues routingDocValues, int segmentDocID) throws IOException {
        if (routingDocValues != null && routingDocValues.advanceExact(segmentDocID)) {
            return routingDocValues.lookupOrd(routingDocValues.ordValue()).utf8ToString();
        }
        return null;
    }
}
