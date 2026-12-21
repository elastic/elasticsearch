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
import org.apache.lucene.codecs.FieldsProducer;
import org.apache.lucene.index.BaseTermsEnum;
import org.apache.lucene.index.FieldInfos;
import org.apache.lucene.index.ImpactsEnum;
import org.apache.lucene.index.MergePolicy;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.SegmentReadState;
import org.apache.lucene.index.SlowImpactsEnum;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.mapper.Uid;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Iterator;
import java.util.Objects;
import java.util.Set;

import static org.elasticsearch.index.codec.tsdb.TSDBSyntheticIdPostingsFormat.SYNTHETIC_ID;
import static org.elasticsearch.index.codec.tsdb.TSDBSyntheticIdPostingsFormat.TIMESTAMP;
import static org.elasticsearch.index.codec.tsdb.TSDBSyntheticIdPostingsFormat.TS_ID;
import static org.elasticsearch.index.codec.tsdb.TSDBSyntheticIdSegmentDetailsLogger.maybeLogSegmentDetails;

/**
 * Produces synthetic _id terms that are computed at runtime from the doc values of other fields like _tsid, @timestamp and
 * _ts_routing_hash.
 */
public class TSDBSyntheticIdFieldsProducer extends FieldsProducer {

    private static final Set<String> FIELDS_NAMES = Set.of(SYNTHETIC_ID);

    /**
     * Number of bytes that follow the _tsid in a synthetic _id: the timestamp and the routing hash.
     */
    private static final int SYNTHETIC_ID_SUFFIX_LENGTH = Long.BYTES + Integer.BYTES;

    private final DocValuesProducer docValuesProducer;
    private final FieldInfos fieldInfos;
    private final int maxDocs;
    private final TsIdSkipIndex.Lazy tsIdSkipIndex;

    /**
     * Number of documents that have a synthetic _id, or -1 if it has not been computed yet. Concurrent callers may compute it more than
     * once, but they all end up with the same value.
     */
    private volatile int docsWithSyntheticId = -1;

    public TSDBSyntheticIdFieldsProducer(SegmentReadState state, DocValuesProducer docValuesProducer) {
        assert assertFieldInfosExist(state.fieldInfos, SYNTHETIC_ID, TIMESTAMP, TS_ID);
        this.docValuesProducer = Objects.requireNonNull(docValuesProducer);
        this.fieldInfos = state.fieldInfos;
        this.maxDocs = state.segmentInfo.maxDoc();
        this.tsIdSkipIndex = new TsIdSkipIndex.Lazy(docValuesProducer, state.fieldInfos, maxDocs);
        maybeLogSegmentDetails(state, docValuesProducer);
    }

    @Override
    public int size() {
        return FIELDS_NAMES.size();
    }

    @Override
    public Iterator<String> iterator() {
        return FIELDS_NAMES.iterator();
    }

    @Override
    public void close() throws IOException {
        IOUtils.close(docValuesProducer);
    }

    @Override
    public void checkIntegrity(MergePolicy.OneMerge merge) throws IOException {}

    @Override
    public Terms terms(String field) {
        assert FIELDS_NAMES.contains(field) : field;
        return new Terms() {
            @Override
            public TermsEnum iterator() {
                return new SyntheticIdTermsEnum();
            }

            @Override
            public BytesRef getMin() throws IOException {
                // Prefer an explicit min over the default Terms#getMin walk so bloom-filter wrappers that
                // delegate here (and checkIndex / relocation prewarm) never rely on incomplete seekCeil probes.
                var docValues = new TSDBSyntheticIdDocValuesHolder(fieldInfos, docValuesProducer, maxDocs, tsIdSkipIndex);
                for (int doc = 0; doc < maxDocs; doc++) {
                    if (docValues.hasTsIdDocValue(doc)) {
                        return docValues.docSyntheticId(doc);
                    }
                }
                return null;
            }

            @Override
            public BytesRef getMax() throws IOException {
                // Documents are sorted by _tsid ascending then @timestamp descending, so the last document
                // with a _tsid holds the lexicographically largest synthetic _id. Override the default
                // Terms#getMax binary search: its incomplete probe keys are not valid synthetic ids and
                // trip extractTimestampFromSyntheticId when seekCeil matches a _tsid.
                var docValues = new TSDBSyntheticIdDocValuesHolder(fieldInfos, docValuesProducer, maxDocs, tsIdSkipIndex);
                for (int doc = maxDocs - 1; doc >= 0; doc--) {
                    if (docValues.hasTsIdDocValue(doc)) {
                        return docValues.docSyntheticId(doc);
                    }
                }
                return null;
            }

            @Override
            public int getDocCount() {
                // All docs have a synthetic id, except NOOP tombstones
                return docsWithSyntheticId();
            }

            @Override
            public long size() {
                return -1; // Number of terms is unknown
            }

            @Override
            public long getSumTotalTermFreq() {
                // Frequencies are not indexed, in which case this must be equal to the sum of the doc frequencies
                return getSumDocFreq();
            }

            @Override
            public long getSumDocFreq() {
                // Every doc that has a synthetic id has exactly one term
                return docsWithSyntheticId();
            }

            @Override
            public boolean hasFreqs() {
                return false;
            }

            @Override
            public boolean hasOffsets() {
                return false;
            }

            @Override
            public boolean hasPositions() {
                return false;
            }

            @Override
            public boolean hasPayloads() {
                return false;
            }
        };
    }

    /**
     * Returns the number of documents that have a synthetic _id in the segment. Computing it can require scanning the segment, so the
     * value is computed on first use and then kept around.
     */
    private int docsWithSyntheticId() {
        int count = docsWithSyntheticId;
        if (count == -1) {
<<<<<<< HEAD
            try {
                count = new TSDBSyntheticIdDocValuesHolder(fieldInfos, docValuesProducer, maxDocs).countDocsWithTsId();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
=======
            count = new TSDBSyntheticIdDocValuesHolder(fieldInfos, docValuesProducer, maxDocs, tsIdSkipIndex).countDocsWithTsId();
>>>>>>> 6116412ba844b5dcc4a8a1be91fe58b2caba25bb
            docsWithSyntheticId = count;
        }
        return count;
    }

    /**
     * Counts the documents that have the synthetic _id term identified by the given _tsid ordinal and timestamp. Documents with the
     * same term are adjacent in the segment, so the count stops at the first document that has a different term.
     *
     * @param docValues  the doc values to read from; they are left positioned on the last document read
     * @param firstDocID the first document that has the term
     * @return the number of documents that have the term, always greater than zero
     */
    private int countDocsWithTerm(TSDBSyntheticIdDocValuesHolder docValues, int firstDocID, int tsIdOrd, long timestamp)
        throws IOException {
        int count = 1;
        for (int docID = firstDocID + 1; docID < maxDocs; docID++) {
            // Skip documents without _tsid (NOOP tombstones)
            if (docValues.hasTsIdDocValue(docID) == false) {
                continue;
            }
            if (docValues.docTsIdOrdinal(docID) != tsIdOrd || docValues.docTimestamp(docID) != timestamp) {
                break;
            }
            count++;
        }
        return count;
    }

    /**
     * {@link TermsEnum} to iterate over documents synthetic _ids.
     */
    class SyntheticIdTermsEnum extends BaseTermsEnum {

        /**
         * Holds all doc values that composed the synthetic _id
         */
        private final TSDBSyntheticIdDocValuesHolder docValues;

        /**
         * Scratch buffer to avoid allocations when building synthetic IDs
         */
        private final BytesRefBuilder scratch = new BytesRefBuilder();

        /**
         * Scratch buffer to build the terms that {@link #seekCeil(BytesRef)} compares the term to seek with. It is distinct from
         * {@link #scratch} because the term to seek can be the one that {@link #term()} returned, which is backed by that buffer.
         */
        private final BytesRefBuilder seekScratch = new BytesRefBuilder();

        /**
         * Current document ID the enum is positioned on. The value is -1 if the terms enum has not been seek ({@link #seekCeil(BytesRef)},
         * {@link #seekExact(BytesRef)}) or step through ({@link #next}). Once the enumeration is exhausted the docID is equal to
         * {@link DocIdSetIterator#NO_MORE_DOCS}.
         */
        private int docID;

        /**
         * Hold the _tsid ordinal and timestamp associated with the current document ID. We keep them around if we needed to fetch them
         * for seeking so that we won't have to fetch them again to build the term.
         */
        private @Nullable Integer docTsIdOrd;
        private @Nullable Long docTimestamp;

        /**
         * Number of documents that have the current term, or -1 if it has not been computed for the current position yet.
         */
        private int termDocFreq;

        /**
         * Doc values used to count the documents of the current term. Counting reads past the current document, so it uses its own
         * doc values rather than moving {@link #docValues} forward, which would then have to be re-created to build the term.
         */
        private @Nullable TSDBSyntheticIdDocValuesHolder docFreqDocValues;

        private SyntheticIdTermsEnum() {
            this.docValues = new TSDBSyntheticIdDocValuesHolder(fieldInfos, docValuesProducer, maxDocs, tsIdSkipIndex);
            resetDocID(-1);
        }

        private void resetDocID(int docID) {
            this.docID = docID;
            this.docTsIdOrd = null;
            this.docTimestamp = null;
            this.termDocFreq = -1;
        }

        /**
         * Loads the _tsid ordinal and timestamp of the current document, if they are not known already.
         */
        private void ensureTermLoaded() throws IOException {
            if (docTsIdOrd == null) {
                docTsIdOrd = docValues.docTsIdOrdinal(docID);
            }
            if (docTimestamp == null) {
                docTimestamp = docValues.docTimestamp(docID);
            }
        }

        private void ensurePositioned() {
            if (docID == -1 || docID == DocIdSetIterator.NO_MORE_DOCS) {
                assert false;
                throw new IllegalStateException("Method should not be called when unpositioned");
            }
        }

        private boolean assertNoMoreDocs() {
            assert docID == DocIdSetIterator.NO_MORE_DOCS : docID;
            assert docTsIdOrd == null : docTsIdOrd;
            assert docTimestamp == null : docTimestamp;
            return true;
        }

        @Override
        public BytesRef next() throws IOException {
            if (docID == DocIdSetIterator.NO_MORE_DOCS) {
                assert assertNoMoreDocs();
                return null;
            }

            if (docID == -1) {
                int nextDocID = 0;
                // Skip documents without _tsid (NOOP tombstones)
                while (nextDocID < maxDocs && docValues.hasTsIdDocValue(nextDocID) == false) {
                    nextDocID++;
                }
                if (maxDocs <= nextDocID) {
                    resetDocID(DocIdSetIterator.NO_MORE_DOCS);
                    return null;
                }
                resetDocID(nextDocID);
                return term();
            }

            // Several documents can have the same term, like the copies of a document that has been updated. They are adjacent in the
            // segment, and the enum is positioned on the first one, so skip the remaining ones in order to return each term only once.
            ensureTermLoaded();
            final int termTsIdOrd = docTsIdOrd;
            final long termTimestamp = docTimestamp;
            for (int nextDocID = docID + 1; nextDocID < maxDocs; nextDocID++) {
                // Skip documents without _tsid (NOOP tombstones)
                if (docValues.hasTsIdDocValue(nextDocID) == false) {
                    continue;
                }
                final int nextDocTsIdOrd = docValues.docTsIdOrdinal(nextDocID);
                final long nextDocTimestamp = docValues.docTimestamp(nextDocID);
                if (nextDocTsIdOrd != termTsIdOrd || nextDocTimestamp != termTimestamp) {
                    resetDocID(nextDocID);
                    docTsIdOrd = nextDocTsIdOrd;
                    docTimestamp = nextDocTimestamp;
                    return term();
                }
            }
            resetDocID(DocIdSetIterator.NO_MORE_DOCS);
            return null;
        }

        /**
         * Positions the enum on the first document of the given _tsid ordinal, which holds the smallest term of that _tsid, or
         * exhausts the enum if there is no such _tsid.
         */
        private SeekStatus seekToFirstTermOfTsIdOrd(int tsIdOrd) throws IOException {
            if (tsIdOrd < docValues.getTsIdValueCount()) {
                int firstDocID = docValues.findFirstDocWithTsIdOrdinalEqualTo(tsIdOrd);
                assert firstDocID != DocIdSetIterator.NO_MORE_DOCS;
                docID = firstDocID;
                docTsIdOrd = tsIdOrd;
                docTimestamp = null;
                return SeekStatus.NOT_FOUND;
            }
            // no docs/terms to iterate on
            resetDocID(DocIdSetIterator.NO_MORE_DOCS);
            return SeekStatus.END;
        }

        /**
         * Seeks to the smallest term that is greater than or equal to the provided one.
         * <p>
         * The provided term is not necessarily a synthetic _id: callers like {@link Terms#intersect}, {@link Terms#getMax()} or
         * CheckIndex seek with arbitrary bytes, that can be shorter or longer than a synthetic _id. A synthetic _id is composed of the
         * _tsid, followed by the timestamp and then by the routing hash, so the provided term is split along the same boundaries, as
         * far as it goes, and each part narrows down the documents that can hold the ceiling.
         * </p>
         */
        @Override
        public SeekStatus seekCeil(BytesRef id) throws IOException {
            assert id != null;
            // Every outcome below moves the enum, so what is known about the previous term no longer holds
            termDocFreq = -1;

            // The synthetic id is Uid-encoded, possibly with a 0xfd escape prefix, so we need to skip that prefix
            // when extracting the tsid. See TsidExtractingIdFieldMapper#writeSyntheticId
            int offset = id.offset;
            int length = id.length;
            if (length > 0) {
                final int firstByte = Byte.toUnsignedInt(id.bytes[offset]);
                if (firstByte > Uid.BASE64_ESCAPE) {
                    // Synthetic terms never start with 0xFE or 0xFF — those bytes are escaped
                    // with 0xFD, so it's safe and correct to return END.
                    resetDocID(DocIdSetIterator.NO_MORE_DOCS);
                    return SeekStatus.END;
                }
                if (firstByte == Uid.BASE64_ESCAPE) {
                    // A valid escaped synthetic _id is [0xFD, b, ...] where b >= 0xFD, because Uid#encodeBase64Id
                    // only prepends 0xFD when the decoded first byte (i.e., b) is >= 0xFD.
                    if (length > 1 && Byte.toUnsignedInt(id.bytes[offset + 1]) >= Uid.BASE64_ESCAPE) {
                        offset++;
                        length--;
                    } else {
                        // This is not a valid escape. Every escaped term is [0xFD, b, ...] with b >= 0xFD and so is greater than the
                        // term to seek, whatever follows its first byte, while every other term is smaller. The ceiling is then the
                        // first escaped term, which is the term of the first _tsid that starts with a byte >= 0xFD. We can't return
                        // END here to keep the seekCeil contract.
                        length = 1;
                    }
                }
            }

            // Find the _tsid that the term to seek starts with, if any. The _tsid of a segment do not necessarily have the same length:
            // it depends on the number of dimensions for indices created before IndexVersions#TSID_SINGLE_PREFIX_BYTE.
            int tsIdOrd = -1;
            int tsidLength = 0;
            if (length > SYNTHETIC_ID_SUFFIX_LENGTH) {
                // A synthetic _id ends with the timestamp and the routing hash, and what precedes them is the _tsid
                final int ord = docValues.lookupTsIdTerm(new BytesRef(id.bytes, offset, length - SYNTHETIC_ID_SUFFIX_LENGTH));
                if (ord >= 0) {
                    tsIdOrd = ord;
                    tsidLength = length - SYNTHETIC_ID_SUFFIX_LENGTH;
                }
            }
            if (tsIdOrd < 0) {
                // Not shaped like a synthetic _id, or its _tsid is not in the segment. Locate the whole term among the _tsid.
                final BytesRef term = new BytesRef(id.bytes, offset, length);
                final int ord = docValues.lookupTsIdTerm(term);
                if (ord >= 0) {
                    // The term is a _tsid, with nothing after it
                    tsIdOrd = ord;
                    tsidLength = length;
                } else {
                    final int ceilTsIdOrd = -ord - 1;
                    // The term can still start with a _tsid, when it is longer or shorter than a synthetic _id is. Such a _tsid is
                    // smaller than the term and, since a _tsid is never the prefix of another one, it is the greatest one that is.
                    final int prefixLength = ceilTsIdOrd > 0 ? docValues.tsIdLengthIfPrefixOf(ceilTsIdOrd - 1, term) : -1;
                    if (prefixLength >= 0) {
                        tsIdOrd = ceilTsIdOrd - 1;
                        tsidLength = prefixLength;
                    } else {
                        // No _tsid matches: the ceiling is the first term of the first _tsid that is greater than the term to seek
                        if (ceilTsIdOrd < docValues.getTsIdValueCount()) {
                            int firstDocID = docValues.findFirstDocWithTsIdOrdinalEqualOrGreaterThan(ceilTsIdOrd);
                            assert firstDocID != DocIdSetIterator.NO_MORE_DOCS;
                            docID = firstDocID;
                            docTsIdOrd = ceilTsIdOrd;
                            docTimestamp = null;
                            return SeekStatus.NOT_FOUND;
                        }
                        // no docs/terms to iterate on
                        resetDocID(DocIdSetIterator.NO_MORE_DOCS);
                        return SeekStatus.END;
                    }
                }
            }

            // What follows the _tsid in the term to seek: for a synthetic _id it is the timestamp followed by the routing hash
            final int suffixOffset = offset + tsidLength;
            final int suffixLength = length - tsidLength;

            // Extract the timestamp. It is stored as (Long.MAX_VALUE - timestamp) in big endian order, so that terms order like the
            // documents of a _tsid do, by descending timestamp. That holds for timestamps before the epoch too: the subtraction
            // overflows for them, which sets the first bit and sorts them after the other ones, and subtracting again below gives
            // the timestamp back. If the term to seek stops before the end of the timestamp, the missing bytes are read as zeros:
            // this is the smallest value that starts with the bytes we have, and so it locates the ceiling.
            long timestampDelta = 0L;
            for (int i = 0; i < Long.BYTES; i++) {
                timestampDelta <<= Byte.SIZE;
                if (i < suffixLength) {
                    timestampDelta |= Byte.toUnsignedLong(id.bytes[suffixOffset + i]);
                }
            }
            final long timestamp = Long.MAX_VALUE - timestampDelta;

            // Find the first document ID matching the _tsid
            int firstDocID = docValues.findFirstDocWithTsIdOrdinalEqualTo(tsIdOrd);
            assert firstDocID != DocIdSetIterator.NO_MORE_DOCS;
            assert firstDocID >= 0 : firstDocID;

            // Use doc values skipper on timestamp to early exit or skip to the first document matching the timestamp
            int nextDocID;
            var skipper = docValues.docValuesSkipperForTimestamp();
            if (skipper != null) {
                if (timestamp > skipper.maxValue()) {
                    // timestamp is greater than the global maximum value in the segment, so the first docID matching the _tsid is
                    // guaranteed to have a smaller timestamp that the one we're looking for and we can early exit at the current docID
                    // position. Note that synthetic ids are generated so that the resulting array of bytes has a natural order that
                    // reflects the order of docs in the segment (_tsid asc then @timestamp desc). So if timestamp > skipper.maxValue(),
                    // it means that the next doc has a @timestamp smaller than what we're looking for.
                    docID = firstDocID;
                    docTsIdOrd = tsIdOrd;
                    docTimestamp = null;
                    return SeekStatus.NOT_FOUND;
                }
                if (skipper.minValue() > timestamp) {
                    // timestamp is smaller than the global minimum value in the segment, so no docs matching the _tsid will also match
                    // the timestamp, so we can early exit at the position of the next _tsid (if there is such one).
                    return seekToFirstTermOfTsIdOrd(tsIdOrd + 1);
                }
                skipper.advance(firstDocID);
                // Within the _tsid, documents are sorted by descending timestamp, so blocks whose minimum timestamp is greater than the
                // one we're looking for only contain documents that precede the ceiling and can be skipped. Blocks that may contain
                // documents of the next _tsid must not be skipped: the ceiling might be their first document, whatever its timestamp.
                final int nextTsIdStartDocID = docValues.findStartDocIDForTsIdOrd(tsIdOrd + 1);
                while (skipper.minDocID(0) != DocIdSetIterator.NO_MORE_DOCS
                    && skipper.maxDocID(0) < nextTsIdStartDocID
                    && skipper.minValue(0) > timestamp) {
                    skipper.advance(skipper.maxDocID(0) + 1);
                }
                if (skipper.minDocID(0) != DocIdSetIterator.NO_MORE_DOCS) {
                    nextDocID = Math.max(firstDocID, skipper.minDocID(0));
                } else {
                    // we exhausted the doc values skipper, scan all docs from first doc matching _tsid
                    nextDocID = firstDocID;
                }
            } else {
                nextDocID = firstDocID;
            }
            // Within a _tsid documents are sorted by descending timestamp, so the target is the first one whose timestamp is
            // not greater than the one sought. Bisect for it; the loop below runs from the result and re-checks both the _tsid
            // and the timestamp.
            final var randomAccessTimestamps = docValues.randomAccessTimestamps();
            if (randomAccessTimestamps != null) {
                int lo = nextDocID;
                int hi = docValues.findEndDocIDForTsIdOrd(tsIdOrd);
                while (lo < hi) {
                    final int mid = (lo + hi) >>> 1;
                    if (randomAccessTimestamps.valueAt(mid) > timestamp) {
                        lo = mid + 1;
                    } else {
                        hi = mid;
                    }
                }
                nextDocID = lo;
            }

            int nextDocTsIdOrd = tsIdOrd;
            long nextDocTimestamp;

            // Iterate over documents to find the first one matching the timestamp
            for (; nextDocID < maxDocs; nextDocID++) {
                // Skip documents without _tsid (NOOP tombstones)
                if (docValues.hasTsIdDocValue(nextDocID) == false) {
                    continue;
                }
                nextDocTimestamp = docValues.docTimestamp(nextDocID);
                if (firstDocID < nextDocID) {
                    // After the first doc, we need to check again if _tsid matches
                    nextDocTsIdOrd = docValues.docTsIdOrdinal(nextDocID);
                }
                if (nextDocTsIdOrd == tsIdOrd && nextDocTimestamp == timestamp) {
                    // The document has the _tsid and the timestamp of the term to seek. Its term is the one sought only if the rest
                    // matches too: the term to seek can stop before the end of the timestamp, can have another routing hash, or can
                    // have more bytes than a synthetic _id has. Compare with the term of the document to tell these cases apart.
                    final int compare = docValues.docSyntheticId(nextDocID, nextDocTsIdOrd, nextDocTimestamp, seekScratch).compareTo(id);
                    if (compare < 0) {
                        // The term to seek is greater than the term of the document, which the next documents might have as well
                        continue;
                    }
                    docID = nextDocID;
                    docTsIdOrd = nextDocTsIdOrd;
                    docTimestamp = nextDocTimestamp;
                    return compare == 0 ? SeekStatus.FOUND : SeekStatus.NOT_FOUND;
                }
                // Remaining docs don't match, position the enum on the last doc seeked
                if (tsIdOrd < nextDocTsIdOrd || nextDocTimestamp < timestamp) {
                    docID = nextDocID;
                    docTsIdOrd = nextDocTsIdOrd;
                    docTimestamp = nextDocTimestamp;
                    return SeekStatus.NOT_FOUND;
                }
            }
            resetDocID(DocIdSetIterator.NO_MORE_DOCS);
            return SeekStatus.END;
        }

        @Override
        public BytesRef term() throws IOException {
            ensurePositioned();
            ensureTermLoaded();
            return docValues.docSyntheticId(docID, docTsIdOrd, docTimestamp, scratch);
        }

        @Override
        public PostingsEnum postings(PostingsEnum reuse, int flags) throws IOException {
            ensurePositioned();
            ensureTermLoaded();
            return new SyntheticIdPostingsEnum(docID, docTsIdOrd, docTimestamp, termDocFreq);
        }

        /**
         * This is an optional method as per the {@link TermsEnum#ord()} documentation that is not supported by the current implementation.
         * This method always throws an {@link UnsupportedOperationException}.
         */
        @Override
        public long ord() {
            throw unsupportedException();
        }

        /**
         * This is an optional method as per the {@link TermsEnum#ord()} documentation that is not supported by the current implementation.
         * This method always throws an {@link UnsupportedOperationException}.
         */
        @Override
        public void seekExact(long ord) {
            throw unsupportedException();
        }

        /**
         * Returns the number of documents that have the current term. A term usually has a single document, but it has more when
         * the segment also holds older copies of a document that has been updated.
         */
        @Override
        public int docFreq() throws IOException {
            ensurePositioned();
            if (termDocFreq == -1) {
                ensureTermLoaded();
                if (docFreqDocValues == null) {
                    docFreqDocValues = new TSDBSyntheticIdDocValuesHolder(fieldInfos, docValuesProducer, maxDocs, tsIdSkipIndex);
                }
                termDocFreq = countDocsWithTerm(docFreqDocValues, docID, docTsIdOrd, docTimestamp);
            }
            return termDocFreq;
        }

        @Override
        public long totalTermFreq() throws IOException {
            // Frequencies are not indexed, in which case this must be equal to the doc frequency
            return docFreq();
        }

        @Override
        public ImpactsEnum impacts(int flags) throws IOException {
            // There are no frequencies nor norms to compute impacts from
            return new SlowImpactsEnum(postings(null, flags));
        }
    }

    class SyntheticIdPostingsEnum extends PostingsEnum {

        private final TSDBSyntheticIdDocValuesHolder docValues;

        /**
         * Current synthetic term the postings is pinned on. Only documents matching those _tsid and timestamp values are returned.
         */
        private final int termTsIdOrd;
        private final long termTimestamp;

        /**
         * Document ID of the first document matching the synthetic term.
         */
        private final int startDocId;

        /**
         * Current document ID.
         */
        private int docID = -1;

        /**
         * Number of documents matching the synthetic term, or -1 if it is not known.
         */
        private final int docFreq;

        private SyntheticIdPostingsEnum(int docID, int termTsIdOrd, long termTimestamp, int docFreq) {
            assert docID < maxDocs : docID + " >= " + maxDocs;
            assert docFreq == -1 || docFreq > 0 : docFreq;
            this.docValues = new TSDBSyntheticIdDocValuesHolder(fieldInfos, docValuesProducer, maxDocs, tsIdSkipIndex);
            this.termTsIdOrd = termTsIdOrd;
            this.termTimestamp = termTimestamp;
            this.startDocId = docID;
            this.docFreq = docFreq;
        }

        @Override
        public int docID() {
            return docID;
        }

        @Override
        public int nextDoc() throws IOException {
            if (docID == DocIdSetIterator.NO_MORE_DOCS) {
                return docID;
            }
            if (docID == -1) {
                docID = startDocId;
                return docID;
            }
            int nextDocID = docID + 1;
            // Skip documents without _tsid (NOOP tombstones)
            while (nextDocID < maxDocs && docValues.hasTsIdDocValue(nextDocID) == false) {
                nextDocID++;
            }
            if (nextDocID < maxDocs) {
                int tsIdOrd = docValues.docTsIdOrdinal(nextDocID);
                if (tsIdOrd == termTsIdOrd) {
                    long timestamp = docValues.docTimestamp(nextDocID);
                    if (timestamp == termTimestamp) {
                        assert Objects.equals(docValues.docRoutingHash(nextDocID), docValues.docRoutingHash(docID));
                        docID = nextDocID;
                        return docID;
                    }
                }
            }
            docID = DocIdSetIterator.NO_MORE_DOCS;
            return docID;
        }

        @Override
        public int advance(int target) throws IOException {
            return slowAdvance(target);
        }

        @Override
        public long cost() {
            // The cost is an estimate: when the number of matching documents is not known, assume a single one. A synthetic _id matches
            // more documents only if the segment holds older copies or a delete tombstone of the document.
            return docFreq == -1 ? 1L : docFreq;
        }

        @Override
        public int freq() throws IOException {
            return 1; // frequencies are not indexed, in which case every matching document has a frequency of 1
        }

        @Override
        public int nextPosition() throws IOException {
            return -1; // not supported
        }

        @Override
        public int startOffset() throws IOException {
            return -1; // not supported
        }

        @Override
        public int endOffset() throws IOException {
            return -1; // not supported
        }

        @Override
        public BytesRef getPayload() throws IOException {
            return null; // not supported
        }
    }

    private static boolean assertFieldInfosExist(FieldInfos fieldInfos, String... fieldNames) {
        assert fieldNames != null && fieldNames.length > 0 : "fieldNames should be > 0";
        for (var fieldName : fieldNames) {
            assert fieldInfos.fieldInfo(fieldName) != null : "field [" + fieldName + "] not found";
        }
        return true;
    }

    private static UnsupportedOperationException unsupportedException() {
        var error = "This method should not be called on this enum";
        return new UnsupportedOperationException(error);
    }
}
