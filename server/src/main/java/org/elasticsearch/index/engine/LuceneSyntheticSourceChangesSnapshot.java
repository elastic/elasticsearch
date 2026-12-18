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
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedDocValues;
<<<<<<< HEAD
=======
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
>>>>>>> 53847fa48b61 (Add updatable doc-values fields (#157749))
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
import java.util.HashSet;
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
    private final long maxMemorySizeInBytes;
    private final StoredFieldLoader storedFieldLoader;
    private final SourceLoader sourceLoader;

    private final boolean routingDocValues;
    private int skippedOperations;
    private long lastSeenSeqNo;

<<<<<<< HEAD
    private record SearchRecord(int index, int docID, boolean isTombstone, long seqNo, long primaryTerm, long version, long size) {
        SearchRecord withIndex(int newIndex) {
            return new SearchRecord(newIndex, docID, isTombstone, seqNo, primaryTerm, version, size);
=======
    private record SearchRecord(
        FieldDoc doc,
        boolean isTombstone,
        boolean isDocValuesUpdate,
        BytesRef docValuesUpdatePayload,
        long seqNo,
        long primaryTerm,
        long version,
        long size
    ) {
        int index() {
            return doc.shardIndex;
        }

        int docID() {
            return doc.doc;
>>>>>>> 53847fa48b61 (Add updatable doc-values fields (#157749))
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
        boolean accessStats
    ) throws IOException {
        super(mapperService, engineSearcher, searchBatchSize, fromSeqNo, toSeqNo, requiredFullRange, accessStats);
        // a MapperService#updateMapping(...) of empty index may not have been invoked and then mappingLookup is empty
        assert engineSearcher.getDirectoryReader().maxDoc() == 0
            || mapperService.mappingLookup().isSourceSynthetic()
            || mapperService.mappingLookup().isSourceColumnarStored()
            : "either an empty index or synthetic/columnar_stored source must be enabled for proper functionality.";
        // ensure we can buffer at least one document
        this.maxMemorySizeInBytes = maxMemorySizeInBytes > 0 ? maxMemorySizeInBytes : 1;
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
        List<SearchRecord> documentsToLoad = new ArrayList<>();
        long accumulatedSize = 0;
        while (accumulatedSize < maxMemorySizeInBytes) {
            if (pendingDocs.isEmpty()) {
                SeqNoBatchCollector.SeqNoBatch batch = nextBatch();
                if (batch.size() == 0) {
                    break;
                }
                pendingDocs.addAll(Arrays.asList(transformBatchToRecords(batch)));
            }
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

    private SearchRecord[] transformBatchToRecords(SeqNoBatchCollector.SeqNoBatch batch) throws IOException {
        int[] positionsInDocOrder = batch.positionsInDocOrder();
        SearchRecord[] documentRecords = new SearchRecord[batch.size()];
        CombinedDocValues combinedDocValues = null;
        int docBase = -1;
        int maxDoc = 0;
        int readerIndex = 0;
        LeafReaderContext leafReaderContext;

        for (int position : positionsInDocOrder) {
            int docID = batch.doc(position);
            if (docID >= docBase + maxDoc) {
                do {
                    leafReaderContext = leaves().get(readerIndex++);
                    docBase = leafReaderContext.docBase;
                    maxDoc = leafReaderContext.reader().maxDoc();
                } while (docID >= docBase + maxDoc);
                combinedDocValues = new CombinedDocValues(leafReaderContext.reader());
            }
            int segmentDocID = docID - docBase;
            var primaryTerm = combinedDocValues.docPrimaryTerm(segmentDocID);
            assert primaryTerm > 0 : "nested child document must be excluded";
<<<<<<< HEAD
            documentRecords[position] = new SearchRecord(
                position,
                docID,
                combinedDocValues.isTombstone(segmentDocID),
                batch.seqNo(position),
=======
            boolean isDocValuesUpdate = combinedDocValues.isDocValuesUpdate(segmentDocID);
            // The delta payload is deep-copied here for every doc in the page, before loadNextBatch applies the byte budget, so peak
            // memory during recovery/CCR is bounded by the page size (search batch size) rather than maxMemorySizeInBytes. This is an
            // accepted limitation: the page size is itself bounded, so the payloads retained between batches stay bounded too.
            var docValuesUpdatePayload = isDocValuesUpdate ? combinedDocValues.docValuesUpdatePayload(segmentDocID) : null;
            documentRecords[index] = new SearchRecord(
                (FieldDoc) scoreDoc,
                combinedDocValues.isTombstone(segmentDocID),
                isDocValuesUpdate,
                docValuesUpdatePayload,
                combinedDocValues.docSeqNo(segmentDocID),
>>>>>>> 53847fa48b61 (Add updatable doc-values fields (#157749))
                primaryTerm,
                combinedDocValues.docVersion(segmentDocID),
                // A doc-values-update history document has no recovery source (size -1), but it does retain a serialized delta payload.
                // Charge that payload to the batch's memory budget so a long run of updates cannot accumulate unbounded in a single batch
                // during recovery or CCR; -1 would leave the budget loop unbounded.
                isDocValuesUpdate ? docValuesUpdatePayload.length : combinedDocValues.recoverySourceSize(segmentDocID)
            );
        }
        return documentRecords;
    }

    private Translog.Operation[] loadDocuments(List<SearchRecord> documentRecords) throws IOException {
        documentRecords.sort(Comparator.comparingInt(doc -> doc.docID()));
        Translog.Operation[] operations = new Translog.Operation[documentRecords.size()];

        int docBase = -1;
        int maxDoc = 0;
        int readerIndex = 0;
        LeafReaderContext leafReaderContext = null;
        LeafStoredFieldLoader leafFieldLoader = null;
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
                    // A doc-values-update history document is reconstructed from its own payload, not through the source loader, so it
                    // is excluded here (it also carries no recovery-source size).
                    if (record.isDocValuesUpdate()) {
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

                // This computed doc ids arrays us used by stored field loader as a heuristic to determine whether to use a sequential
                // stored field reader (which bulk loads stored fields and avoids decompressing the same blocks multiple times). For
                // source loader, it is also used as a heuristic for bulk reading doc values (E.g. SingletonDocValuesLoader).
                int[] nextDocIdArray = nextDocIds.toArray();
                leafFieldLoader = storedFieldLoader.getLoader(leafReaderContext, nextDocIdArray);
                // Where a field was updated in place, its live column holds the latest value, not the one written at this operation's
                // sequence number. Overlay the captured pre-image so the source loader reconstructs the original value for updated
                // documents; documents never updated read the live column unchanged.
                LeafReaderContext sourceContext = preImageSourceContext(leafReaderContext);
                leafSourceLoader = sourceLoader.leaf(sourceContext, nextDocIdArray);
                if (routingDocValues) {
                    leafRoutingDocValues = leafReaderContext.reader().getSortedDocValues(RoutingFieldMapper.NAME);
                }
                if (columnarId) {
                    leafIdDocValues = DocValues.getBinary(leafReaderContext.reader(), IdFieldMapper.NAME);
                }
                setNextSyntheticFieldsReader(leafReaderContext);
            }
            int segmentDocID = docRecord.docID() - docBase;
            leafFieldLoader.advanceTo(segmentDocID);
            operations[docRecord.index()] = createOperation(
                docRecord,
                leafFieldLoader,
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
        if (docRecord.isDocValuesUpdate()) {
            assert docRecord.isTombstone() == false : "a doc-values-update history document must not be a tombstone";
            assert assertDocSoftDeleted(context.reader(), segmentDocID) : "doc-values update but soft_deletes field is not set";
            return Translog.DocValuesUpdate.fromHistoryPayload(
                docRecord.seqNo(),
                docRecord.primaryTerm(),
                docRecord.version(),
                docRecord.docValuesUpdatePayload()
            );
        } else if (docRecord.isTombstone() && id == null) {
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

    /**
     * Returns the context to load {@code _source} from: the leaf itself when it holds no pre-images, or a view that overlays the captured
     * pre-image of every updated field otherwise. The updated fields are discovered from the segment's own marker columns, so the overlay
     * never depends on the current mapping.
     */
    private static LeafReaderContext preImageSourceContext(LeafReaderContext leafReaderContext) {
        Set<String> preImageFields = null;
        for (FieldInfo fieldInfo : leafReaderContext.reader().getFieldInfos()) {
            String field = DocValuesUpdatePreImage.fieldForPresenceColumn(fieldInfo.name);
            if (field != null) {
                if (preImageFields == null) {
                    preImageFields = new HashSet<>();
                }
                preImageFields.add(field);
            }
        }
        if (preImageFields == null) {
            return leafReaderContext;
        }
        return new DocValuesUpdatePreImageLeafReader(leafReaderContext.reader(), preImageFields).getContext();
    }

    private static String readRoutingFromDocValues(SortedDocValues routingDocValues, int segmentDocID) throws IOException {
        if (routingDocValues != null && routingDocValues.advanceExact(segmentDocID)) {
            return routingDocValues.lookupOrd(routingDocValues.ordValue()).utf8ToString();
        }
        return null;
    }
}
