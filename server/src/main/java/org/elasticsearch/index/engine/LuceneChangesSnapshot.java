/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.engine;

import org.apache.lucene.codecs.StoredFieldsReader;
import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.StoredFields;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.lucene.index.SequentialStoredFieldsLeafReader;
import org.elasticsearch.core.Assertions;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.fieldvisitor.FieldsVisitor;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.RoutingFieldMapper;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.SourceLoader;
import org.elasticsearch.index.mapper.SourceLoader.SyntheticVectorsLoader;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.translog.Translog;
import org.elasticsearch.search.lookup.Source;
import org.elasticsearch.transport.Transports;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * A {@link Translog.Snapshot} from changes in a Lucene index
 */
public final class LuceneChangesSnapshot extends SearchBasedChangesSnapshot {
    private static final int COLUMNAR_ID_ALLOWANCE = 64;

    private long lastSeenSeqNo;
    private int skippedOperations;
    private final boolean singleConsumer;

    private int docIndex = 0;
    private int maxDocIndex;
    private ParallelArray parallelArray;
    private FieldsVisitor[] preloadedFields = new FieldsVisitor[0];
    private final long maxPreloadedSourceBytes;
    private final CircuitBreaker breaker;
    private long reservedBreakerBytes;
    private long reservedArrayBytes;

    private int storedFieldsReaderOrd = -1;
    private StoredFieldsReader storedFieldsReader = null;
    private final SyntheticVectorsLoader syntheticVectorPatchLoader;
    private final MappingLookup mappingLookup;
    private SyntheticVectorsLoader.Leaf syntheticVectorPatchLoaderLeaf;

    private final DocValuesOrdinalToRoutingLookup ordinalToRoutingLookup;

    private final Thread creationThread; // for assertion

    /**
     * Creates a new "translog" snapshot from Lucene for reading operations whose seq# in the specified range.
     *
     * @param mapperService     the mapper service for this index
     * @param engineSearcher    the internal engine searcher which will be taken over if the snapshot is opened successfully
     * @param searchBatchSize   the number of documents should be returned by each search
     * @param fromSeqNo         the min requesting seq# - inclusive
     * @param toSeqNo           the maximum requesting seq# - inclusive
     * @param requiredFullRange if true, the snapshot will strictly check for the existence of operations between fromSeqNo and toSeqNo
     * @param singleConsumer    true if the snapshot is accessed by a single thread that creates the snapshot
     * @param accessStats       true if the stats of the snapshot can be accessed via {@link #totalOperations()}
     * @param maxPreloadedSourceBytes the most bytes of source to read ahead of time; zero turns the read-ahead off
     * @param breaker           the circuit breaker that accounts for the sources read ahead of time
     */
    public LuceneChangesSnapshot(
        MapperService mapperService,
        Engine.Searcher engineSearcher,
        int searchBatchSize,
        long fromSeqNo,
        long toSeqNo,
        boolean requiredFullRange,
        boolean singleConsumer,
        boolean accessStats,
        long maxPreloadedSourceBytes,
        CircuitBreaker breaker
    ) throws IOException {
        super(mapperService, engineSearcher, searchBatchSize, fromSeqNo, toSeqNo, requiredFullRange, accessStats);
        this.maxPreloadedSourceBytes = maxPreloadedSourceBytes;
        this.breaker = breaker;
        assert breaker != null;
        this.creationThread = Assertions.ENABLED ? Thread.currentThread() : null;
        this.singleConsumer = singleConsumer;
        // sized for the first window when it is filled
        this.parallelArray = new ParallelArray(0, columnarId);
        this.lastSeenSeqNo = fromSeqNo - 1;
        final SeqNoBatchCollector.SeqNoBatch window = nextWindow();
        this.maxDocIndex = window.size();
        this.mappingLookup = mapperService.mappingLookup();
        this.syntheticVectorPatchLoader = mappingLookup.syntheticVectorsLoader(null);
        RoutingFieldMapper routingMapper = (RoutingFieldMapper) mapperService.mappingLookup().getMapper(RoutingFieldMapper.NAME);
        boolean routingStoredAsDocValues = routingMapper != null && routingMapper.docValues();
        this.ordinalToRoutingLookup = routingStoredAsDocValues ? new DocValuesOrdinalToRoutingLookup() : null;
        try {
            fillParallelArray(window);
        } catch (Exception e) {
            releaseMemory();
            throw e;
        }
    }

    @Override
    public void close() throws IOException {
        assert assertAccessingThread();
        try {
            releaseMemory();
        } finally {
            super.close();
        }
    }

    @Override
    public int totalOperations() {
        assert assertAccessingThread();
        return super.totalOperations();
    }

    @Override
    public int skippedOperations() {
        assert assertAccessingThread();
        return skippedOperations;
    }

    @Override
    protected Translog.Operation nextOperation() throws IOException {
        assert assertAccessingThread();
        Translog.Operation op = null;
        for (int idx = nextDocIndex(); idx != -1; idx = nextDocIndex()) {
            op = readDocAsOp(idx);
            if (op != null) {
                break;
            }
        }
        return op;
    }

    private boolean assertAccessingThread() {
        assert singleConsumer == false || creationThread == Thread.currentThread()
            : "created by [" + creationThread + "] != current thread [" + Thread.currentThread() + "]";
        assert Transports.assertNotTransportThread("reading changes snapshot may involve slow IO");
        return true;
    }

    private int nextDocIndex() throws IOException {
        // we have processed all docs in the current search - fetch the next batch
        if (docIndex == maxDocIndex && docIndex > 0) {
            var window = nextWindow();
            fillParallelArray(window);
            docIndex = 0;
            maxDocIndex = window.size();
        }
        if (docIndex < maxDocIndex) {
            int idx = docIndex;
            docIndex++;
            return idx;
        }
        return -1;
    }

    private void fillParallelArray(SeqNoBatchCollector.SeqNoBatch batch) throws IOException {
        releasePreloadedSources();
        final int size = batch.size();
        if (size > 0) {
            // repeated sequence numbers can make a window larger than the arrays we have
            if (size > parallelArray.docID.length) {
                // The arrays are needed to read any operation, so they are counted but never refused
                final long arrayBytes = estimatedWindowBytes(size, columnarId);
                breaker.addWithoutBreaking(arrayBytes - reservedArrayBytes);
                reservedArrayBytes = arrayBytes;
                parallelArray = new ParallelArray(size, columnarId);
                preloadedFields = new FieldsVisitor[size];
            }
            parallelArray.useSequentialStoredFieldsReader = singleConsumer && size >= 10 && batch.hasConsecutiveDocs();
            if (parallelArray.useSequentialStoredFieldsReader == false) {
                storedFieldsReaderOrd = -1;
                storedFieldsReader = null;
            }
            // Documents are visited in docID order, and so all leaves are visited in order. When the documents of
            // a window are scattered over the segments, the stored fields are read in this same pass, so that each
            // stored fields block is decompressed once for the whole window instead of once for every batch.
            boolean preloadStoredFields = parallelArray.useSequentialStoredFieldsReader == false && maxPreloadedSourceBytes > 0;
            long preloadedSourceBytes = 0;
            final int[] positionsInDocOrder = parallelArray.useSequentialStoredFieldsReader ? null : batch.positionsInDocOrder();
            int docBase = -1;
            int maxDoc = 0;
            int readerIndex = 0;
            CombinedDocValues combinedDocValues = null;
            LeafReaderContext leaf = null;
            SortedDocValues routingDocValues = null;
            BinaryDocValues idDocValues = null;
            StoredFields leafStoredFields = null;
            for (int i = 0; i < size; i++) {
                final int index = positionsInDocOrder == null ? i : positionsInDocOrder[i];
                final int docID = batch.doc(index);
                if (docID >= docBase + maxDoc) {
                    do {
                        leaf = leaves().get(readerIndex++);
                        docBase = leaf.docBase;
                        maxDoc = leaf.reader().maxDoc();
                    } while (docID >= docBase + maxDoc);
                    leafStoredFields = null;
                    combinedDocValues = new CombinedDocValues(leaf.reader());
                    if (ordinalToRoutingLookup != null) {
                        routingDocValues = leaf.reader().getSortedDocValues(RoutingFieldMapper.NAME);
                    }
                    if (parallelArray.columnarIds != null) {
                        idDocValues = DocValues.getBinary(leaf.reader(), IdFieldMapper.NAME);
                    }
                }
                final int segmentDocID = docID - docBase;
                parallelArray.leafReaderContexts[index] = leaf;
                parallelArray.docID[index] = docID;
                parallelArray.seqNo[index] = batch.seqNo(index);
                parallelArray.primaryTerm[index] = combinedDocValues.docPrimaryTerm(segmentDocID);
                parallelArray.version[index] = combinedDocValues.docVersion(segmentDocID);
                parallelArray.isTombStone[index] = combinedDocValues.isTombstone(segmentDocID);
                parallelArray.isDocValuesUpdate[index] = combinedDocValues.isDocValuesUpdate(segmentDocID);
                if (parallelArray.isDocValuesUpdate[index]) {
                    parallelArray.docValuesUpdatePayload[index] = combinedDocValues.docValuesUpdatePayload(segmentDocID);
                }
                parallelArray.hasRecoverySource[index] = combinedDocValues.hasRecoverySource(segmentDocID);
                if (ordinalToRoutingLookup != null) {
                    // If _routing isn't configured to be required then isn't guaranteed that all documents have a routing value.
                    // This why this docId check is required here.
                    if (routingDocValues != null && routingDocValues.advanceExact(segmentDocID)) {
                        parallelArray.routingOrdinals[index] = routingDocValues.ordValue();
                    } else {
                        parallelArray.routingOrdinals[index] = -1;
                    }
                }
                if (idDocValues != null) {
                    if (idDocValues.advanceExact(segmentDocID)) {
                        parallelArray.columnarIds[index] = BytesRef.deepCopyOf(idDocValues.binaryValue());
                    } else {
                        parallelArray.columnarIds[index] = null;
                    }
                }
                if (preloadStoredFields) {
                    if (leafStoredFields == null) {
                        // the documents are visited in increasing docID order, which suits the sequential reader
                        leafStoredFields = singleConsumer && leaf.reader() instanceof SequentialStoredFieldsLeafReader sequentialLeaf
                            ? sequentialLeaf.getSequentialStoredFieldsReader()
                            : leaf.reader().storedFields();
                        setNextSyntheticFieldsReader(leaf);
                    }
                    final FieldsVisitor fields = new FieldsVisitor(true, sourceFieldName(parallelArray.hasRecoverySource[index]));
                    leafStoredFields.document(segmentDocID, fields);
                    final int sourceLength = fields.source() == null ? 0 : fields.source().length();
                    if (preloadedSourceBytes + sourceLength <= maxPreloadedSourceBytes && tryReserveBreakerBytes(sourceLength)) {
                        preloadedFields[index] = fields;
                        preloadedSourceBytes += sourceLength;
                    } else {
                        preloadStoredFields = false;
                    }
                }
            }
        }
    }

    // The read-ahead is optional, so a lack of memory stops it instead of failing the request. The
    // request breaker is checked first, as it would check itself, so that running out of its own
    // headroom is not recorded as a trip. The reservation still goes through the breaker, so that the
    // parent breaker is consulted; it can only refuse when the node is really short of memory.
    private boolean tryReserveBreakerBytes(int bytes) {
        final long limit = breaker.getLimit();
        if (limit >= 0 && (breaker.getUsed() + bytes) * breaker.getOverhead() > limit) {
            return false;
        }
        try {
            breaker.addEstimateBytesAndMaybeBreak(bytes, "changes_snapshot_preloaded_source");
        } catch (CircuitBreakingException e) {
            return false;
        }
        reservedBreakerBytes += bytes;
        return true;
    }

    static long estimatedWindowBytes(int size, boolean columnarId) {
        return ParallelArray.estimatedBytes(size, columnarId);
    }

    private void releasePreloadedSources() {
        Arrays.fill(preloadedFields, null);
        if (reservedBreakerBytes > 0) {
            breaker.addWithoutBreaking(-reservedBreakerBytes);
            reservedBreakerBytes = 0;
        }
    }

    private void releaseMemory() {
        releasePreloadedSources();
        parallelArray = new ParallelArray(0, columnarId);
        preloadedFields = new FieldsVisitor[0];
        if (reservedArrayBytes > 0) {
            breaker.addWithoutBreaking(-reservedArrayBytes);
            reservedArrayBytes = 0;
        }
    }

    private static String sourceFieldName(boolean hasRecoverySource) {
        return hasRecoverySource ? SourceFieldMapper.RECOVERY_SOURCE_NAME : SourceFieldMapper.NAME;
    }

    static int countOperations(Engine.Searcher engineSearcher, IndexSettings indexSettings, long fromSeqNo, long toSeqNo)
        throws IOException {
        if (fromSeqNo < 0 || toSeqNo < 0 || fromSeqNo > toSeqNo) {
            throw new IllegalArgumentException("Invalid range; from_seqno [" + fromSeqNo + "], to_seqno [" + toSeqNo + "]");
        }
        return newIndexSearcher(engineSearcher).count(rangeQuery(indexSettings, fromSeqNo, toSeqNo));
    }

    private Translog.Operation readDocAsOp(int docIndex) throws IOException {
        final LeafReaderContext leaf = parallelArray.leafReaderContexts[docIndex];
        final int segmentDocID = parallelArray.docID[docIndex] - leaf.docBase;
        final long primaryTerm = parallelArray.primaryTerm[docIndex];
        assert primaryTerm > 0 : "nested child document must be excluded";
        final long seqNo = parallelArray.seqNo[docIndex];
        // Only pick the first seen seq#
        if (seqNo == lastSeenSeqNo) {
            skippedOperations++;
            return null;
        }
        final long version = parallelArray.version[docIndex];
        final FieldsVisitor preloaded = preloadedFields[docIndex];
        final FieldsVisitor fields;
        if (preloaded != null) {
            // release the buffered source as soon as it is consumed; the circuit breaker bytes remain reserved
            // until the next window is loaded or the snapshot is closed
            preloadedFields[docIndex] = null;
            fields = preloaded;
            setNextSyntheticFieldsReader(leaf);
        } else {
            fields = new FieldsVisitor(true, sourceFieldName(parallelArray.hasRecoverySource[docIndex]));
            if (parallelArray.useSequentialStoredFieldsReader) {
                if (storedFieldsReaderOrd != leaf.ord) {
                    if (leaf.reader() instanceof SequentialStoredFieldsLeafReader) {
                        storedFieldsReader = ((SequentialStoredFieldsLeafReader) leaf.reader()).getSequentialStoredFieldsReader();
                        storedFieldsReaderOrd = leaf.ord;
                        setNextSyntheticFieldsReader(leaf);
                    } else {
                        storedFieldsReader = null;
                        storedFieldsReaderOrd = -1;
                    }
                }
            }

            if (storedFieldsReader != null) {
                assert singleConsumer : "Sequential access optimization must not be enabled for multiple consumers";
                assert parallelArray.useSequentialStoredFieldsReader;
                assert storedFieldsReaderOrd == leaf.ord : storedFieldsReaderOrd + " != " + leaf.ord;
                storedFieldsReader.document(segmentDocID, fields);
            } else {
                setNextSyntheticFieldsReader(leaf);
                leaf.reader().storedFields().document(segmentDocID, fields);
            }
        }
        final boolean isDocValuesUpdate = parallelArray.isDocValuesUpdate[docIndex];
        final BytesReference source = fields.source() != null && fields.source().length() > 0
            ? addSyntheticFields(
                Source.fromBytes(fields.source()),
                segmentDocID,
                // _recovery_source is the unfiltered original, so it keeps the key order that a filtered _source can lose
                parallelArray.hasRecoverySource[docIndex] == false && mappingLookup.storesSourceWithoutKeyOrder()
            ).internalSourceRef()
            : fields.source();

        String routing;
        if (ordinalToRoutingLookup != null) {
            assert fields.routing() == null : "routing shouldn't exist in stored fields if doc_values is enabled for routing field";
            int routingOrdinal = parallelArray.routingOrdinals[docIndex];
            routing = ordinalToRoutingLookup.lookupRoutingOrdinal(leaf, routingOrdinal);
        } else {
            routing = fields.routing();
        }

        // The raw _id bytes are the uid for both non-slice (Uid.encodeId) and slice (compound) indices.
        final String fieldId = fields.id();
        final BytesRef idBytes = parallelArray.columnarIds != null ? parallelArray.columnarIds[docIndex]
            : fieldId != null ? Uid.encodeId(fieldId)
            : null;
        final boolean isTombstone = parallelArray.isTombStone[docIndex];

        final Translog.Operation op;
        if (isDocValuesUpdate) {
            assert isTombstone == false : "a doc-values-update history document must not be a tombstone";
            assert assertDocSoftDeleted(leaf.reader(), segmentDocID) : "doc-values update but soft_deletes field is not set";
            op = Translog.DocValuesUpdate.fromHistoryPayload(seqNo, primaryTerm, version, parallelArray.docValuesUpdatePayload[docIndex]);
        } else if (isTombstone && idBytes == null) {
            op = new Translog.NoOp(seqNo, primaryTerm, fields.source().utf8ToString());
            assert version == 1L : "Noop tombstone should have version 1L; actual version [" + version + "]";
            assert assertDocSoftDeleted(leaf.reader(), segmentDocID) : "Noop but soft_deletes field is not set [" + op + "]";
        } else {
            if (isTombstone) {
                // idBytes is already a stable copy: columnar ids are deep-copied into the parallel array, and the
                // document-mode branch allocates a fresh BytesRef via Uid.encodeId.
                op = new Translog.Delete(idBytes, seqNo, primaryTerm, version);
                assert assertDocSoftDeleted(leaf.reader(), segmentDocID) : "Delete op but soft_deletes field is not set [" + op + "]";
            } else {
                if (source == null) {
                    // TODO: Callers should ask for the range that source should be retained. Thus we should always
                    // check for the existence source once we make peer-recovery to send ops after the local checkpoint.
                    if (requiredFullRange) {
                        throw new MissingHistoryOperationsException(
                            "source not found for seqno=" + seqNo + " from_seqno=" + fromSeqNo + " to_seqno=" + toSeqNo
                        );
                    } else {
                        skippedOperations++;
                        return null;
                    }
                }
                // TODO: pass the latest timestamp from engine.
                final long autoGeneratedIdTimestamp = -1;
                op = new Translog.Index(idBytes, seqNo, primaryTerm, version, source, routing, autoGeneratedIdTimestamp);
            }
        }
        assert fromSeqNo <= op.seqNo() && op.seqNo() <= toSeqNo && lastSeenSeqNo < op.seqNo()
            : "Unexpected operation; "
                + "last_seen_seqno ["
                + lastSeenSeqNo
                + "], from_seqno ["
                + fromSeqNo
                + "], to_seqno ["
                + toSeqNo
                + "], op ["
                + op
                + "]";
        lastSeenSeqNo = op.seqNo();
        return op;
    }

    @Override
    protected void setNextSyntheticFieldsReader(LeafReaderContext context) throws IOException {
        super.setNextSyntheticFieldsReader(context);
        if (syntheticVectorPatchLoader != null) {
            syntheticVectorPatchLoaderLeaf = syntheticVectorPatchLoader.leaf(context);
        }
    }

    @Override
    protected Source addSyntheticFields(Source source, int segmentDocID) throws IOException {
        return addSyntheticFields(source, segmentDocID, mappingLookup.storesSourceWithoutKeyOrder());
    }

    /**
     * @param sourceIsFiltered whether {@code source} lost the order of its keys as it was filtered by the mapping when indexed
     */
    private Source addSyntheticFields(Source source, int segmentDocID, boolean sourceIsFiltered) throws IOException {
        if (syntheticVectorPatchLoaderLeaf == null) {
            return super.addSyntheticFields(source, segmentDocID);
        }
        List<SourceLoader.SyntheticVectorPatch> patches = new ArrayList<>();
        syntheticVectorPatchLoaderLeaf.load(segmentDocID, patches);
        if (patches.size() == 0) {
            return super.addSyntheticFields(source, segmentDocID);
        }
        var newSource = SourceLoader.applySyntheticVectors(source, patches, sourceIsFiltered);
        return super.addSyntheticFields(newSource, segmentDocID);
    }

    private static final class DocValuesOrdinalToRoutingLookup {

        private int routingDocValuesOrd = -1;
        private SortedDocValues routingDocValuesReader;

        String lookupRoutingOrdinal(LeafReaderContext leaf, int routingOrdinal) throws IOException {
            if (routingOrdinal == -1) {
                return null;
            }

            if (routingDocValuesOrd != leaf.ord) {
                routingDocValuesReader = leaf.reader().getSortedDocValues(RoutingFieldMapper.NAME);
                routingDocValuesOrd = leaf.ord;
            }
            if (routingDocValuesReader != null) {
                return routingDocValuesReader.lookupOrd(routingOrdinal).utf8ToString();
            }
            return null;
        }
    }

    private static final class ParallelArray {
        final LeafReaderContext[] leafReaderContexts;
        final int[] docID;
        final long[] version;
        final long[] seqNo;
        final long[] primaryTerm;
        final boolean[] isTombStone;
        final boolean[] isDocValuesUpdate;
        final BytesRef[] docValuesUpdatePayload;
        final boolean[] hasRecoverySource;
        final int[] routingOrdinals;
        final BytesRef[] columnarIds;
        boolean useSequentialStoredFieldsReader = false;

        // per document: the arrays below, the reference in preloadedFields and an allowance for a copied id
        static long estimatedBytes(int size, boolean columnarId) {
            final long perDoc = 2L * Integer.BYTES + 3L * Long.BYTES + 2 + 2L * RamUsageEstimator.NUM_BYTES_OBJECT_REF;
            final long columnarIdPerDoc = columnarId ? RamUsageEstimator.NUM_BYTES_OBJECT_REF + COLUMNAR_ID_ALLOWANCE : 0;
            return size * (perDoc + columnarIdPerDoc);
        }

        ParallelArray(int size, boolean columnarId) {
            docID = new int[size];
            version = new long[size];
            seqNo = new long[size];
            primaryTerm = new long[size];
            isTombStone = new boolean[size];
            isDocValuesUpdate = new boolean[size];
            docValuesUpdatePayload = new BytesRef[size];
            hasRecoverySource = new boolean[size];
            routingOrdinals = new int[size];
            Arrays.fill(routingOrdinals, -1);
            leafReaderContexts = new LeafReaderContext[size];
            if (columnarId) {
                columnarIds = new BytesRef[size];
            } else {
                columnarIds = null;
            }
        }
    }

    // for testing
    boolean useSequentialStoredFieldsReader() {
        return storedFieldsReader != null;
    }
}
