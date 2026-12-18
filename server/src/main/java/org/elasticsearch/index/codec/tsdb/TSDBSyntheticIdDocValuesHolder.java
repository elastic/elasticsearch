/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.tsdb;

import org.apache.lucene.codecs.DocValuesProducer;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.DocValuesSkipIndexType;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.index.SortedNumericDocValues;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.StringHelper;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.index.mapper.TsidExtractingIdFieldMapper;
import org.elasticsearch.index.mapper.Uid;

import java.io.IOException;

/**
 * Holds all the doc values used in the {@link TSDBSyntheticIdFieldsProducer.SyntheticIdTermsEnum},
 * {@link TSDBSyntheticIdFieldsProducer.SyntheticIdPostingsEnum} and {@link TSDBSyntheticIdStoredFieldsReader} to lookup and to build
 * synthetic _ids, along with some utility methods to access doc values.
 * <p>
 * It holds the instance of {@link DocValuesProducer} used to create the sorted doc values for _tsid, @timestamp and
 * _ts_routing_hash. Because doc values can only advance, they are re-created from the {@link DocValuesProducer} when we need to
 * seek backward.
 * </p>
 */
class TSDBSyntheticIdDocValuesHolder {

    private final FieldInfo tsIdFieldInfo;
    private final FieldInfo timestampFieldInfo;
    private final FieldInfo routingHashFieldInfo;
    private final @Nullable FieldInfo tombstoneFieldInfo;
    private final @Nullable FieldInfo softDeletesFieldInfo;
    private final DocValuesProducer docValuesProducer;
    private final int maxDocs;
    private final boolean hasTsIdSkipper;
    private final boolean hasTimestampSkipper;
    // null when the holder never seeks _tsid ordinals
    private final @Nullable TsIdSkipIndex.Lazy tsIdSkipIndex;

    private SortedNumericDocValues timestampDocValues; // sorted desc. order
    private SortedDocValues routingHashDocValues; // sorted asc. order
    private SortedDocValues tsIdDocValues; // sorted asc. order
    private NumericDocValues tombstoneDocValues;
    private NumericDocValues softDeletesDocValues;
    // Resolved once; null when the layout only supports iteration.
    private RandomAccessNumericValues randomAccessTimestamps;
    private boolean randomAccessTimestampsResolved;
    private RandomAccessNumericValues randomAccessTsIdOrds;
    private boolean randomAccessTsIdOrdsResolved;
    // The skipper intervals of the two latest ordinals looked up, see seekTsIdInterval.
    private int tsIdIntervalOrd = -1;
    private int tsIdIntervalStart;
    private int tsIdIntervalEnd;
    private int prevTsIdIntervalOrd = -1;
    private int prevTsIdIntervalStart;
    private int prevTsIdIntervalEnd;
    // Keep around the latest tsId ordinal and value
    private int cachedTsIdOrd = -1;
    private BytesRef cachedTsId;

    TSDBSyntheticIdDocValuesHolder(
        FieldInfos fieldInfos,
        DocValuesProducer docValuesProducer,
        int maxDocs,
        @Nullable TsIdSkipIndex.Lazy tsIdSkipIndex
    ) {
        this.maxDocs = maxDocs;
        this.tsIdSkipIndex = tsIdSkipIndex;
        this.tsIdFieldInfo = safeFieldInfo(fieldInfos, TSDBSyntheticIdPostingsFormat.TS_ID);
        this.timestampFieldInfo = safeFieldInfo(fieldInfos, TSDBSyntheticIdPostingsFormat.TIMESTAMP);
        this.routingHashFieldInfo = safeFieldInfo(fieldInfos, TSDBSyntheticIdPostingsFormat.TS_ROUTING_HASH);
        this.tombstoneFieldInfo = fieldInfos.fieldInfo(SeqNoFieldMapper.TOMBSTONE_NAME);
        this.softDeletesFieldInfo = fieldInfos.fieldInfo(Lucene.SOFT_DELETES_FIELD);
        this.docValuesProducer = docValuesProducer;
        this.hasTsIdSkipper = tsIdFieldInfo.docValuesSkipIndexType() != DocValuesSkipIndexType.NONE;
        this.hasTimestampSkipper = timestampFieldInfo.docValuesSkipIndexType() != DocValuesSkipIndexType.NONE;
    }

    private FieldInfo safeFieldInfo(FieldInfos fieldInfos, String fieldName) {
        var fi = fieldInfos.fieldInfo(fieldName);
        if (fi == null) {
            var message = "Field [" + fieldName + "] does not exist";
            assert false : message;
            throw new IllegalArgumentException(message);
        }
        return fi;
    }

    /**
     * Returns the _tsid ordinal value for a given docID. The document ID must exist and must have a value for the field.
     *
     * @param docID the docID
     * @return the _tsid ordinal value
     * @throws IOException if any I/O exception occurs
     */
    int docTsIdOrdinal(int docID) throws IOException {
        if (tsIdDocValues == null || tsIdDocValues.docID() > docID) {
            tsIdDocValues = docValuesProducer.getSorted(tsIdFieldInfo);
            cachedTsIdOrd = -1;
            cachedTsId = null;
        }
        boolean found = tsIdDocValues.advanceExact(docID);
        if (found == false) {
            throw new IllegalStateException("No _tsid value for docID " + docID);
        }
        return tsIdDocValues.ordValue();
    }

    /**
     * Returns the timestamp value for a given docID. The document ID must exist and must have a value for the field.
     *
     * @param docID the docID
     * @return the timestamp value
     * @throws IOException if any I/O exception occurs
     */
    long docTimestamp(int docID) throws IOException {
        if (timestampDocValues == null || timestampDocValues.docID() > docID) {
            timestampDocValues = docValuesProducer.getSortedNumeric(timestampFieldInfo);
        }
        boolean found = timestampDocValues.advanceExact(docID);
        assert found : "No value found for field [" + timestampFieldInfo.getName() + "] and docID " + docID;
        assert timestampDocValues.docValueCount() == 1;
        return timestampDocValues.nextValue();
    }

    /**
     * Returns the routing hash value for a given docID. The document ID must exist and must have a value for the field.
     *
     * @param docID the docID
     * @return the routing hash value
     * @throws IOException if any I/O exception occurs
     */
    BytesRef docRoutingHash(int docID) throws IOException {
        if (routingHashDocValues == null || routingHashDocValues.docID() > docID) {
            routingHashDocValues = docValuesProducer.getSorted(routingHashFieldInfo);
        }
        boolean found = routingHashDocValues.advanceExact(docID);
        assert found : "No value found for field [" + routingHashFieldInfo.getName() + "] and docID " + docID;
        return routingHashDocValues.lookupOrd(routingHashDocValues.ordValue());
    }

    /**
     * Lookup if a given _tsid exists, returning a positive ordinal if it exists otherwise it returns -insertionPoint-1.
     *
     * @param tsId the _tsid to look up
     * @return a positive ordinal if the _tsid exists, else returns -insertionPoint-1.
     * @throws IOException if any I/O exception occurs
     */
    int lookupTsIdTerm(BytesRef tsId) throws IOException {
        int compare = Integer.MAX_VALUE;
        if (cachedTsId != null) {
            compare = cachedTsId.compareTo(tsId);
            if (compare == 0) {
                return cachedTsIdOrd;
            }
        }
        if (tsIdDocValues == null || compare > 0) {
            tsIdDocValues = docValuesProducer.getSorted(tsIdFieldInfo);
            cachedTsIdOrd = -1;
            cachedTsId = null;
        }
        int ordinal = tsIdDocValues.lookupTerm(tsId);
        if (0 <= ordinal) {
            cachedTsIdOrd = ordinal;
            cachedTsId = BytesRef.deepCopyOf(tsId);
        }
        return ordinal;
    }

    /**
     * Lookup the _tsid value for the given ordinal.
     *
     * @param tsIdOrdinal the _tsid  ordinal
     * @return the _tsid value
     * @throws IOException if any I/O exception occurs
     */
    BytesRef lookupTsIdOrd(int tsIdOrdinal) throws IOException {
        if (cachedTsIdOrd != -1 && cachedTsIdOrd == tsIdOrdinal) {
            return cachedTsId;
        }
        if (tsIdDocValues == null || tsIdDocValues.ordValue() > tsIdOrdinal) {
            tsIdDocValues = docValuesProducer.getSorted(tsIdFieldInfo);
            cachedTsIdOrd = -1;
            cachedTsId = null;
        }
        assert 0 <= tsIdOrdinal : tsIdOrdinal;
        assert tsIdOrdinal < tsIdDocValues.getValueCount() : tsIdOrdinal;
        var tsId = tsIdDocValues.lookupOrd(tsIdOrdinal);
        if (tsId != null) {
            cachedTsIdOrd = tsIdOrdinal;
            cachedTsId = BytesRef.deepCopyOf(tsId);
        }
        return tsId;
    }

    /**
     * Use a doc values skipper to find a starting document ID for the provided _tsid ordinal. The returned document ID might have the
     * exact _tsid ordinal provided, or a lower one; every document before it is guaranteed to have a lower _tsid ordinal. Returns
     * {@link DocIdSetIterator#NO_MORE_DOCS} if the provided ordinal is greater than every ordinal in the segment.
     *
     * @param tsIdOrd the _tsid ordinal
     * @return a docID to start scanning documents from in order to find the first document ID matching the provided _tsid
     * @throws IOException if any I/O exception occurs
     */
    int findStartDocIDForTsIdOrd(int tsIdOrd) throws IOException {
        assert tsIdOrd >= 0 : tsIdOrd;
        if (hasTsIdSkipper == false) {
            return 0;
        }
        seekTsIdInterval(tsIdOrd);
        return tsIdIntervalStart;
    }

    /**
     * Sets {@code tsIdIntervalStart} and {@code tsIdIntervalEnd} to the first skipper interval that holds a _tsid ordinal of at least
     * {@code tsIdOrd}, both {@link DocIdSetIterator#NO_MORE_DOCS} if the ordinal is outside the segment range. The first document with
     * such an ordinal lies in that interval. The two latest ordinals are cached, as a seek asks for {@code ord} and {@code ord + 1}.
     */
    private void seekTsIdInterval(int tsIdOrd) throws IOException {
        if (tsIdIntervalOrd == tsIdOrd) {
            return;
        }
        final int ord = tsIdIntervalOrd;
        final int start = tsIdIntervalStart;
        final int end = tsIdIntervalEnd;
        tsIdIntervalOrd = prevTsIdIntervalOrd;
        tsIdIntervalStart = prevTsIdIntervalStart;
        tsIdIntervalEnd = prevTsIdIntervalEnd;
        prevTsIdIntervalOrd = ord;
        prevTsIdIntervalStart = start;
        prevTsIdIntervalEnd = end;
        if (tsIdIntervalOrd == tsIdOrd) {
            return;
        }
        final TsIdSkipIndex index = tsIdSkipIndex == null ? null : tsIdSkipIndex.get();
        if (index != null) {
            final int interval = index.intervalFor(tsIdOrd);
            tsIdIntervalStart = interval < 0 ? DocIdSetIterator.NO_MORE_DOCS : index.minDocID(interval);
            tsIdIntervalEnd = interval < 0 ? DocIdSetIterator.NO_MORE_DOCS : index.maxDocID(interval);
        } else {
            var skipper = docValuesProducer.getSkipper(tsIdFieldInfo);
            assert skipper != null;
            if (skipper.minValue() > tsIdOrd || tsIdOrd > skipper.maxValue()) {
                tsIdIntervalStart = DocIdSetIterator.NO_MORE_DOCS;
                tsIdIntervalEnd = DocIdSetIterator.NO_MORE_DOCS;
            } else {
                skipper.advance(tsIdOrd, Long.MAX_VALUE);
                tsIdIntervalStart = skipper.minDocID(0);
                tsIdIntervalEnd = skipper.maxDocID(0);
            }
        }
        tsIdIntervalOrd = tsIdOrd;
    }

    /**
     * Returns the first document ID whose _tsid ordinal is greater than {@code tsIdOrd}, or {@code maxDocs} if there is none. When the
     * column does not support random access this is only a lower bound.
     */
    int findEndDocIDForTsIdOrd(int tsIdOrd) throws IOException {
        final int end = bisectFirstDocWithTsIdOrdinalAtLeast(tsIdOrd + 1);
        if (end >= 0) {
            return end == DocIdSetIterator.NO_MORE_DOCS ? maxDocs : end;
        }
        return Math.min(maxDocs, findStartDocIDForTsIdOrd(tsIdOrd + 1));
    }

    /**
     * Find the first document that has a _tsid equal or greater than the provided _tsid ordinal, returning its document ID. If no
     * document is found, the method returns {@link DocIdSetIterator#NO_MORE_DOCS}.
     * <p>
     * Warning: This method can be slow because it potentially scans many documents in the segment.
     * </p>
     */
    int findFirstDocWithTsIdOrdinalEqualOrGreaterThan(int tsIdOrd) throws IOException {
        int startDocId = findStartDocIDForTsIdOrd(tsIdOrd);
        assert startDocId != DocIdSetIterator.NO_MORE_DOCS : startDocId;

        // recreate even if doc values are already on the same ordinal, to ensure the method returns the first doc
        if (tsIdDocValues == null || (cachedTsIdOrd != -1 && cachedTsIdOrd >= tsIdOrd) || tsIdDocValues.docID() > startDocId) {
            tsIdDocValues = docValuesProducer.getSorted(tsIdFieldInfo);
            cachedTsIdOrd = -1;
            cachedTsId = null;
        }
        assert 0 <= tsIdOrd : tsIdOrd;
        assert tsIdOrd < tsIdDocValues.getValueCount() : tsIdOrd;

        final int bisected = bisectFirstDocWithTsIdOrdinalAtLeast(tsIdOrd);
        if (bisected == DocIdSetIterator.NO_MORE_DOCS) {
            cachedTsIdOrd = -1;
            cachedTsId = null;
            return DocIdSetIterator.NO_MORE_DOCS;
        }
        if (bisected >= 0) {
            startDocId = bisected;
        }

        for (int docID = startDocId; docID != DocIdSetIterator.NO_MORE_DOCS; docID = tsIdDocValues.nextDoc()) {
            // Skip documents without _tsid (NOOP tombstones)
            if (tsIdDocValues.advanceExact(docID) == false) {
                continue;
            }
            var ord = tsIdDocValues.ordValue();
            if (ord == tsIdOrd || tsIdOrd < ord) {
                if (ord != cachedTsIdOrd) {
                    cachedTsId = BytesRef.deepCopyOf(tsIdDocValues.lookupOrd(ord));
                    cachedTsIdOrd = ord;
                }
                return docID;
            }
        }
        cachedTsIdOrd = -1;
        cachedTsId = null;
        assert false : "Method must be called with an existing _tsid ordinal: " + tsIdOrd;
        return DocIdSetIterator.NO_MORE_DOCS;
    }

    /**
     * Find the first document that has a _tsid equal to the provided _tsid ordinal, returning its document ID. If no document is found,
     * the method returns {@link DocIdSetIterator#NO_MORE_DOCS}.
     * <p>
     * Warning: This method can be slow because it potentially scans many documents in the segment.
     * </p>
     */
    int findFirstDocWithTsIdOrdinalEqualTo(int tsIdOrd) throws IOException {
        int startDocId = findStartDocIDForTsIdOrd(tsIdOrd);
        assert startDocId != DocIdSetIterator.NO_MORE_DOCS : startDocId;

        // recreate even if doc values are already on the same ordinal, to ensure the method returns the first doc
        if (tsIdDocValues == null || (cachedTsIdOrd != -1 && cachedTsIdOrd >= tsIdOrd) || tsIdDocValues.docID() > startDocId) {
            tsIdDocValues = docValuesProducer.getSorted(tsIdFieldInfo);
            cachedTsIdOrd = -1;
            cachedTsId = null;
        }
        assert 0 <= tsIdOrd : tsIdOrd;
        assert tsIdOrd < tsIdDocValues.getValueCount() : tsIdOrd;

        final int bisected = bisectFirstDocWithTsIdOrdinalAtLeast(tsIdOrd);
        if (bisected == DocIdSetIterator.NO_MORE_DOCS) {
            cachedTsIdOrd = -1;
            cachedTsId = null;
            return DocIdSetIterator.NO_MORE_DOCS;
        }
        if (bisected >= 0) {
            startDocId = bisected;
        }

        for (int docID = startDocId; docID != DocIdSetIterator.NO_MORE_DOCS; docID = tsIdDocValues.nextDoc()) {
            // Skip documents without _tsid (NOOP tombstones)
            if (tsIdDocValues.advanceExact(docID) == false) {
                continue;
            }
            var ord = tsIdDocValues.ordValue();
            if (ord == tsIdOrd) {
                if (ord != cachedTsIdOrd) {
                    cachedTsId = BytesRef.deepCopyOf(tsIdDocValues.lookupOrd(ord));
                    cachedTsIdOrd = ord;
                }
                return docID;
            } else if (tsIdOrd < ord) {
                break;
            }
        }
        cachedTsIdOrd = -1;
        cachedTsId = null;
        assert false : "Method must be called with an existing _tsid ordinal: " + tsIdOrd;
        return DocIdSetIterator.NO_MORE_DOCS;
    }

    @Nullable
    DocValuesSkipper docValuesSkipperForTimestamp() throws IOException {
        if (hasTimestampSkipper == false) {
            return null;
        }
        var skipper = docValuesProducer.getSkipper(timestampFieldInfo);
        assert skipper != null;
        return skipper;
    }

    /** Returns a random access reader over the timestamp column, or {@code null} if it only supports iteration. */
    @Nullable
    RandomAccessNumericValues randomAccessTimestamps() throws IOException {
        if (randomAccessTimestampsResolved == false) {
            randomAccessTimestampsResolved = true;
            // Single valued, so the sorted numeric wraps a plain numeric column.
            var unwrapped = DocValues.unwrapSingleton(docValuesProducer.getSortedNumeric(timestampFieldInfo));
            if (unwrapped instanceof RandomAccessNumericValues.Provider provider) {
                randomAccessTimestamps = provider.tryRandomAccess();
            }
        }
        return randomAccessTimestamps;
    }

    /** Returns a random access reader over the _tsid ordinals, or {@code null} if the column only supports iteration. */
    @Nullable
    private RandomAccessNumericValues randomAccessTsIdOrdinals() throws IOException {
        if (randomAccessTsIdOrdsResolved == false) {
            randomAccessTsIdOrdsResolved = true;
            if (docValuesProducer.getSorted(tsIdFieldInfo) instanceof RandomAccessNumericValues.Provider provider) {
                randomAccessTsIdOrds = provider.tryRandomAccess();
            }
        }
        return randomAccessTsIdOrds;
    }

    /**
     * Returns the first document whose _tsid ordinal is at least {@code tsIdOrd}, found by bisection since ordinals ascend with
     * document id, or {@code -1} when the column only supports iteration. The skipper narrows the search to one interval.
     */
    private int bisectFirstDocWithTsIdOrdinalAtLeast(int tsIdOrd) throws IOException {
        final var ords = randomAccessTsIdOrdinals();
        if (ords == null) {
            return -1;
        }
        int from = 0;
        int to = maxDocs;
        if (hasTsIdSkipper) {
            seekTsIdInterval(tsIdOrd);
            if (tsIdIntervalStart == DocIdSetIterator.NO_MORE_DOCS) {
                return DocIdSetIterator.NO_MORE_DOCS;
            }
            from = tsIdIntervalStart;
            to = Math.min(maxDocs, tsIdIntervalEnd + 1);
        }
        final int first = ords.firstDocWithValueAtLeast(tsIdOrd, from, to);
        return first == maxDocs ? DocIdSetIterator.NO_MORE_DOCS : first;
    }

    int getTsIdValueCount() throws IOException {
        if (tsIdDocValues == null) {
            tsIdDocValues = docValuesProducer.getSorted(tsIdFieldInfo);
        }
        return tsIdDocValues.getValueCount();
    }

    /**
     * Returns the length of the _tsid that has the given ordinal if the provided bytes start with that _tsid, or -1 otherwise.
     */
    int tsIdLengthIfPrefixOf(int tsIdOrdinal, BytesRef bytes) throws IOException {
        if (tsIdDocValues == null) {
            tsIdDocValues = docValuesProducer.getSorted(tsIdFieldInfo);
        }
        assert 0 <= tsIdOrdinal : tsIdOrdinal;
        assert tsIdOrdinal < tsIdDocValues.getValueCount() : tsIdOrdinal;
        // Looking up an ordinal does not depend on the document the doc values are positioned on, and leaves it untouched
        final BytesRef tsId = tsIdDocValues.lookupOrd(tsIdOrdinal);
        return StringHelper.startsWith(bytes, tsId) ? tsId.length : -1;
    }

    /**
     * Returns true if the document has a _tsid doc value.
     * NOOP tombstones don't have _tsid doc values and return false.
     */
    boolean hasTsIdDocValue(int docID) throws IOException {
        if (tsIdDocValues == null || tsIdDocValues.docID() > docID) {
            tsIdDocValues = docValuesProducer.getSorted(tsIdFieldInfo);
            cachedTsIdOrd = -1;
            cachedTsId = null;
        }
        boolean hasTsId = tsIdDocValues.advanceExact(docID);
        assert hasTsId || assertNoOpTombstone(docID);
        return hasTsId;
    }

    /**
     * Returns the number of documents that have a _tsid doc value, which is the number of documents that have a synthetic _id.
     * NOOP tombstones don't have a _tsid and are not counted.
     * <p>
     * This relies on the doc values producers returning the exact number of documents with a value as the cost of the iterator, rather
     * than an estimate: the number of documents of the segment if they all have a value, or the number of values of the single-valued
     * field otherwise.
     * </p>
     */
    int countDocsWithTsId() throws IOException {
        return Math.toIntExact(docValuesProducer.getSorted(tsIdFieldInfo).cost());
    }

    private boolean assertNoOpTombstone(int docID) throws IOException {
        assert isTombstone(docID) : "Document " + docID + " has no _tsid but is not a tombstone";
        assert isSoftDeleted(docID) : "Document " + docID + " has no _tsid but is not soft-deleted";
        return true;
    }

    private boolean isTombstone(int docID) throws IOException {
        if (tombstoneFieldInfo == null) {
            return false;
        }
        if (tombstoneDocValues == null || tombstoneDocValues.docID() > docID) {
            tombstoneDocValues = docValuesProducer.getNumeric(tombstoneFieldInfo);
        }
        return tombstoneDocValues.advanceExact(docID) && tombstoneDocValues.longValue() > 0;
    }

    private boolean isSoftDeleted(int docID) throws IOException {
        if (softDeletesFieldInfo == null) {
            return false;
        }
        if (softDeletesDocValues == null || softDeletesDocValues.docID() > docID) {
            softDeletesDocValues = docValuesProducer.getNumeric(softDeletesFieldInfo);
        }
        return softDeletesDocValues.advanceExact(docID) && softDeletesDocValues.longValue() == 1;
    }

    /**
     * Returns the synthetic _id for a given document ID. Document must exist.
     *
     * @param   docID the document ID
     * @return  the synthetic _id
     * @throws IOException if any I/O exception occurs
     */
    BytesRef docSyntheticId(int docID) throws IOException {
        return docSyntheticId(docID, docTsIdOrdinal(docID), docTimestamp(docID), null);
    }

    BytesRef docSyntheticId(int docID, int docTsIdOrd, long docTimestamp, @Nullable BytesRefBuilder scratch) throws IOException {
        final var tsId = lookupTsIdOrd(docTsIdOrd);
        final var routingHashBytes = docRoutingHash(docID);

        // The synthetic _id starts with the tsId bytes. If the first byte is >= BASE64_ESCAPE (0xfd),
        // it could be misinterpreted as the UTF8 (0xff) or NUMERIC (0xfe) encoding prefixes used
        // elsewhere in ID handling. In that case, we prepend an escape byte to avoid ambiguity.
        // See Uid#encodeBase64Id which applies the same escaping logic when encoding IDs.
        final boolean needsEscape = Byte.toUnsignedInt(tsId.bytes[tsId.offset]) >= Uid.BASE64_ESCAPE;
        final int offset = needsEscape ? 1 : 0;
        final int length = TsidExtractingIdFieldMapper.syntheticIdLength(tsId) + offset;

        if (scratch != null) {
            scratch.grow(length);
            if (needsEscape) {
                scratch.setByteAt(0, (byte) Uid.BASE64_ESCAPE);
            }
            TsidExtractingIdFieldMapper.writeSyntheticId(tsId, docTimestamp, routingHashBytes, scratch.bytes(), offset);
            scratch.setLength(length);
            return scratch.get();
        }

        // Fallback without scratch (allocates)
        byte[] bytes = new byte[length];
        if (needsEscape) {
            bytes[0] = (byte) Uid.BASE64_ESCAPE;
        }
        TsidExtractingIdFieldMapper.writeSyntheticId(tsId, docTimestamp, routingHashBytes, bytes, offset);
        return new BytesRef(bytes);
    }
}
