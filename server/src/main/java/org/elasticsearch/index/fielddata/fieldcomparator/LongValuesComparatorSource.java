/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.index.fielddata.fieldcomparator;

import org.apache.lucene.index.BinaryDocValues;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.DocValuesType;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.NumericDocValues;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.search.BinarySortField;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.FieldComparator;
import org.apache.lucene.search.LeafFieldComparator;
import org.apache.lucene.search.LongValues;
import org.apache.lucene.search.Pruning;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.lucene.DocValuesSkippers;
import org.elasticsearch.common.time.DateUtils;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.IndexSortConfig;
import org.elasticsearch.index.fielddata.DenseLongValues;
import org.elasticsearch.index.fielddata.FieldData;
import org.elasticsearch.index.fielddata.IndexFieldData;
import org.elasticsearch.index.fielddata.IndexNumericFieldData;
import org.elasticsearch.index.fielddata.IndexNumericFieldData.NumericType;
import org.elasticsearch.index.fielddata.LeafNumericFieldData;
import org.elasticsearch.index.fielddata.SortedNumericLongValues;
import org.elasticsearch.index.fielddata.plain.MultiValuedBinaryDocValuesSortField;
import org.elasticsearch.index.fielddata.plain.SortedNumericIndexFieldData;
import org.elasticsearch.index.mapper.BinaryDocValuesFormat;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.MultiValuedBinaryDocValuesField;
import org.elasticsearch.lucene.comparators.XLongComparator;
import org.elasticsearch.lucene.comparators.XNumericComparator;
import org.elasticsearch.lucene.queries.SortFieldRange;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.MultiValueMode;
import org.elasticsearch.search.sort.BucketedSort;
import org.elasticsearch.search.sort.SortOrder;

import java.io.IOException;
import java.util.Objects;
import java.util.function.Function;

/**
 * Comparator source for long values.
 */
public class LongValuesComparatorSource extends IndexFieldData.XFieldComparatorSource {

    final IndexNumericFieldData indexFieldData;
    private final Function<SortedNumericLongValues, SortedNumericLongValues> converter;
    private final NumericType targetNumericType;

    private boolean alwaysMatchTailQuery = false;
    private SortFieldRange matchTailRange = SortFieldRange.ALL;
    private boolean matchTailBeforeFirstHit = true;

    public LongValuesComparatorSource(
        IndexNumericFieldData indexFieldData,
        @Nullable Object missingValue,
        MultiValueMode sortMode,
        Nested nested,
        NumericType targetNumericType
    ) {
        this(indexFieldData, missingValue, sortMode, nested, null, targetNumericType);
    }

    public LongValuesComparatorSource(
        IndexNumericFieldData indexFieldData,
        @Nullable Object missingValue,
        MultiValueMode sortMode,
        Nested nested,
        Function<SortedNumericLongValues, SortedNumericLongValues> converter,
        NumericType targetNumericType
    ) {
        super(missingValue, sortMode, nested);
        this.indexFieldData = indexFieldData;
        this.converter = converter;
        this.targetNumericType = targetNumericType;
    }

    @Override
    public SortField.Type reducedType() {
        return SortField.Type.LONG;
    }

    public void setMatchTailQuery() {
        setMatchTailQuery(SortFieldRange.ALL);
    }

    /**
     * Reads only the documents at the end of the range of each segment that the query matches, instead of the whole segment. The
     * query must match exactly the documents that have a value in {@code queryRange} on the sort field, see {@link SortFieldRange#exact}.
     */
    public void setMatchTailQuery(SortFieldRange queryRange) {
        setMatchTailQuery(queryRange, true);
    }

    /**
     * Like {@link #setMatchTailQuery(SortFieldRange)}. If {@code startBeforeFirstHit} is false, the tail starts only after the
     * collector has seen the hits that it needs to count, and has a full queue, as the competitive iterator of a sort does. The
     * collector counts the hits up to a threshold, so that it can say that there are at least that many.
     */
    public void setMatchTailQuery(SortFieldRange queryRange, boolean startBeforeFirstHit) {
        this.alwaysMatchTailQuery = true;
        this.matchTailRange = queryRange;
        this.matchTailBeforeFirstHit = startBeforeFirstHit;
    }

    /**
     * Like {@link #maybeMarkAsMatchTail(IndexSortConfig, MappingLookup, Sort, SortFieldRange)} for a query that matches all documents.
     */
    public static void maybeMarkAsMatchTail(IndexSortConfig indexSortConfig, MappingLookup mappingLookup, @Nullable Sort sort) {
        maybeMarkAsMatchTail(indexSortConfig, mappingLookup, sort, SortFieldRange.ALL);
    }

    /**
     * Enables the match tail optimization if {@code sort} has one key that is ascending on {@code @timestamp}, the index is sorted
     * by descending {@code @timestamp}, and the data stream timestamp mapper is enabled. The caller must check that the query matches
     * exactly the documents with a value in {@code queryRange} on {@code @timestamp}, see {@link SortFieldRange#exact}, and has no
     * {@code search_after}. The tail is set before the first hit, so the caller must also check that the collector does not filter
     * or count hits.
     */
    public static void maybeMarkAsMatchTail(
        IndexSortConfig indexSortConfig,
        MappingLookup mappingLookup,
        @Nullable Sort sort,
        SortFieldRange queryRange
    ) {
        maybeMarkAsMatchTail(indexSortConfig, mappingLookup, sort, queryRange, true);
    }

    /**
     * Like {@link #maybeMarkAsMatchTail(IndexSortConfig, MappingLookup, Sort, SortFieldRange)}. If {@code startBeforeFirstHit} is false,
     * the caller needs the collector to count hits, so the tail starts after it has counted them, see
     * {@link #setMatchTailQuery(SortFieldRange, boolean)}.
     */
    public static void maybeMarkAsMatchTail(
        IndexSortConfig indexSortConfig,
        MappingLookup mappingLookup,
        @Nullable Sort sort,
        SortFieldRange queryRange,
        boolean startBeforeFirstHit
    ) {
        if (sort == null || indexSortConfig.containsDescendingTimestampSort() == false) {
            return;
        }
        // The data stream timestamp mapper makes sure that new documents have exactly one @timestamp value
        if (mappingLookup.isDataStreamTimestampFieldEnabled() == false) {
            return;
        }
        // Documents with the same timestamp come in any order, so a second sort key can prefer documents before the tail. A point
        // in time search adds one, _shard_doc.
        if (sort.getSort().length != 1) {
            return;
        }
        SortField primarySort = sort.getSort()[0];
        if (primarySort.getReverse() || Objects.equals(primarySort.getField(), "@timestamp") == false) {
            return;
        }
        if (primarySort.getComparatorSource() instanceof LongValuesComparatorSource source) {
            source.setMatchTailQuery(queryRange, startBeforeFirstHit);
        }
    }

    /** Whether the search reads only the tail of each segment, where it can. Visible for tests. */
    public boolean isMatchTailQuery() {
        return alwaysMatchTailQuery;
    }

    private SortedNumericLongValues loadDocValues(LeafReaderContext context) {
        final LeafNumericFieldData data = indexFieldData.load(context);
        SortedNumericLongValues values;
        if (data instanceof SortedNumericIndexFieldData.NanoSecondFieldData) {
            values = ((SortedNumericIndexFieldData.NanoSecondFieldData) data).getLongValuesAsNanos();
        } else {
            values = data.getLongValues();
        }
        return converter != null ? converter.apply(values) : values;
    }

    DenseLongValues getLongValues(LeafReaderContext context, long missingValue) throws IOException {
        final SortedNumericLongValues values = loadDocValues(context);
        if (nested == null) {
            var longValues = sortMode.select(values);
            if (longValues instanceof DenseLongValues denseLongValues) {
                return denseLongValues;
            } else {
                return FieldData.replaceMissing(longValues, missingValue);
            }
        }
        final BitSet rootDocs = nested.rootDocs(context);
        final DocIdSetIterator innerDocs = nested.innerDocs(context);
        final int maxChildren = nested.getNestedSort() != null ? nested.getNestedSort().getMaxChildren() : Integer.MAX_VALUE;
        return sortMode.select(values, missingValue, rootDocs, innerDocs, maxChildren);
    }

    @Override
    public FieldComparator<?> newComparator(String fieldname, int numHits, Pruning enableSkipping, boolean reversed) {
        assert indexFieldData == null || fieldname.equals(indexFieldData.getFieldName());

        final long lMissingValue = (Long) missingObject(missingValue, reversed);
        return new XLongComparator(numHits, fieldname, lMissingValue, reversed, enableSkipping) {
            @Override
            public LeafFieldComparator getLeafComparator(LeafReaderContext context) throws IOException {
                final int maxDoc = context.reader().maxDoc();
                return new LongLeafComparator(context) {
                    @Override
                    protected NumericDocValues getNumericDocValues(LeafReaderContext context, String field) throws IOException {
                        return wrap(getLongValues(context, lMissingValue), maxDoc);
                    }

                    @Override
                    protected XNumericComparator<Long>.CompetitiveDISIBuilder buildCompetitiveDISIBuilder(LeafReaderContext context)
                        throws IOException {
                        if (alwaysMatchTailQuery == false
                            || segmentSortedByDescTimestamp(context) == false
                            || allDocsHaveExactlyOneValue(context, fieldname) == false) {
                            return super.buildCompetitiveDISIBuilder(context);
                        }
                        int maxDoc = context.reader().maxDoc();
                        int start = matchTailStart(context.reader(), fieldname, numHits);
                        if (start == NO_MATCH_TAIL) {
                            return super.buildCompetitiveDISIBuilder(context);
                        }
                        return new CompetitiveDISIBuilder(this) {
                            @Override
                            protected void setScorer(Scorable scorer) throws IOException {
                                // Jump to the tail now, not after the queue is full. A dense match-all scorer collects the whole segment in
                                // one call, so an update made during collection comes too late. The collector must not need to
                                // see every hit.
                                // After the collector has counted its hits and has a full queue, a new segment starts with the tail too, as
                                // no hit of it may need a new bottom, which is when the sort would update the iterator.
                                if (matchTailBeforeFirstHit || (hitsThresholdReached && queueFull)) {
                                    doUpdateCompetitiveIterator();
                                }
                            }

                            @Override
                            protected int docCount() {
                                return maxDoc; // missing values are never competitive
                            }

                            @Override
                            protected void doUpdateCompetitiveIterator() throws IOException {
                                // A range that no document of the segment is in starts at the end of the segment
                                this.competitiveIterator.update(
                                    start < maxDoc ? DocIdSetIterator.range(start, maxDoc) : DocIdSetIterator.empty()
                                );
                            }
                        };
                    }
                };
            }
        };
    }

    @Override
    public BucketedSort newBucketedSort(
        BigArrays bigArrays,
        SortOrder sortOrder,
        DocValueFormat format,
        int bucketSize,
        BucketedSort.ExtraData extra
    ) {
        final long lMissingValue = (Long) missingObject(missingValue, sortOrder == SortOrder.DESC);
        return new BucketedSort.ForLongs(bigArrays, sortOrder, format, bucketSize, extra) {
            @Override
            public Leaf forLeaf(LeafReaderContext ctx) throws IOException {
                return new Leaf(ctx) {
                    private final LongValues docValues = getLongValues(ctx, lMissingValue);
                    private long docValue;

                    @Override
                    protected boolean advanceExact(int doc) throws IOException {
                        if (docValues.advanceExact(doc)) {
                            docValue = docValues.longValue();
                            return true;
                        }
                        return false;
                    }

                    @Override
                    protected long docValue() {
                        return docValue;
                    }
                };
            }
        };
    }

    @Override
    public Object missingObject(Object missingValue, boolean reversed) {
        if (targetNumericType == NumericType.DATE_NANOSECONDS) {
            // special case to prevent negative values that would cause invalid nanosecond ranges
            if (sortMissingFirst(missingValue) || sortMissingLast(missingValue)) {
                final boolean min = sortMissingFirst(missingValue) ^ reversed;
                return min ? 0L : DateUtils.MAX_NANOSECOND;
            }
        }
        return super.missingObject(missingValue, reversed);
    }

    protected static NumericDocValues wrap(DenseLongValues longValues, int maxDoc) {
        return new NumericDocValues() {

            int doc = -1;

            @Override
            public long longValue() throws IOException {
                return longValues.longValue();
            }

            @Override
            public boolean advanceExact(int target) throws IOException {
                doc = target;
                return longValues.advanceExact(target);
            }

            @Override
            public int docID() {
                return doc;
            }

            @Override
            public int nextDoc() throws IOException {
                return advance(doc + 1);
            }

            @Override
            public int advance(int target) throws IOException {
                if (target >= maxDoc) {
                    return doc = NO_MORE_DOCS;
                }
                // All documents are guaranteed to have a value, as all invocations of getLongValues
                // always return `true` from `advanceExact()`
                boolean hasValue = longValues.advanceExact(target);
                assert hasValue : "LongValuesComparatorSource#wrap called with a LongValues that has missing values";
                doc = target;
                return target;
            }

            @Override
            public long cost() {
                // dense over [0, maxDoc)
                return maxDoc;
            }
        };
    }

    private static boolean firstAndLastDocumentsHaveValue(SortedSetDocValues values, int maxDoc) throws IOException {
        return values.advanceExact(0) && values.advanceExact(maxDoc - 1);
    }

    // Checks that the current segment is either directly sorted by descending timestamp,
    // or that it is sorted by host.name and then timestamp, where host.name has either no
    // values or only a single value, so timestamp is effectively the primary sort.
    private static boolean segmentSortedByDescTimestamp(LeafReaderContext context) throws IOException {
        Sort sort = context.reader().getMetaData().sort();
        if (sort == null) {
            return false;
        }
        for (SortField sortField : sort.getSort()) {
            if ("@timestamp".equals(sortField.getField())) {
                return sortField.getReverse();
            }
            if (isHostNameSingletonInSegment(context, sortField)) {
                continue;
            }
            return false;
        }
        return false;
    }

    private static final int NO_MATCH_TAIL = -1;

    /**
     * The first document that the match tail reads in a segment where every document has exactly one value, or
     * {@link #NO_MATCH_TAIL} if the range of the query cannot be found. The query matches only documents in the range, so it
     * still filters the documents from there on.
     * <p>
     * The segment is sorted by descending value, so the documents in the range are one range of the segment, and the ones with the
     * smallest values are at its end, just before the first document below the lower bound. The skipper tells which blocks have
     * only values in the range. A document at the end of the last of those blocks is in the tail, and so are the
     * {@code numHits + 1} ones before it. Deleted documents may be among them, so the tail starts that many documents earlier.
     * If there are not that many blocks in the range, the tail starts at the first document that can be in the range.
     */
    private int matchTailStart(LeafReader reader, String field, int numHits) throws IOException {
        if (matchTailRange.equals(SortFieldRange.ALL)) {
            return Math.max(0, reader.numDocs() - numHits - 1);
        }
        DocValuesSkipper skipper = DocValuesSkippers.get(reader, field);
        if (skipper == null) {
            return NO_MATCH_TAIL;
        }
        long lower = matchTailRange.lower();
        long upper = matchTailRange.upper();
        int maxDoc = reader.maxDoc();
        if (lower > upper || lower > skipper.maxValue() || upper < skipper.minValue()) {
            return maxDoc;
        }
        // The first document that can be in the range, and from where on all documents are at most the upper bound
        int firstPossible = 0;
        int below = 0;
        if (skipper.maxValue() > upper) {
            skipper.advance(Long.MIN_VALUE, upper);
            firstPossible = skipper.minDocID(0);
            below = skipper.maxDocID(0) + 1;
        }
        // Before this document all documents are at least the lower bound
        int above = maxDoc;
        if (skipper.minValue() < lower) {
            skipper.advance(Long.MIN_VALUE, lower - 1);
            above = skipper.minDocID(0);
        }
        int needed = numHits + 1 + (maxDoc - reader.numDocs());
        return above - below >= needed ? above - needed : firstPossible;
    }

    /**
     * Whether every document of the segment has exactly one value for the field, false if that can't be determined cheaply.
     * <p>
     * The tail holds the best hits only then. Documents without a value sort last, so they can fill the end of the segment. And the
     * segment order uses one value of a multi-valued document while the sort can use another. The data stream timestamp mapper rejects
     * both for new documents, but an index that got the mapper later can have old documents with no value or with many.
     * A runtime field that shadows {@code @timestamp} is never single-valued, so its values, which are not in index sort order, are
     * rejected here too.
     */
    private boolean allDocsHaveExactlyOneValue(LeafReaderContext context, String field) throws IOException {
        LeafReader reader = context.reader();
        if (allDocsHaveValue(reader, field) == false) {
            return false;
        }
        if (indexFieldData == null) {
            return DocValues.unwrapSingleton(DocValues.getSortedNumeric(reader, field)) != null;
        }
        return loadDocValues(context).isSingleton();
    }

    private static boolean allDocsHaveValue(LeafReader reader, String field) throws IOException {
        DocValuesSkipper skipper = DocValuesSkippers.get(reader, field);
        if (skipper != null) {
            return skipper.docCount() == reader.maxDoc();
        }
        PointValues points = reader.getPointValues(field);
        return points != null && points.getDocCount() == reader.maxDoc();
    }

    private static boolean isHostNameSingletonInSegment(LeafReaderContext context, SortField sortField) throws IOException {
        if (Objects.equals(sortField.getField(), "host.name") == false) {
            return false;
        }
        LeafReader reader = context.reader();
        SortedSetDocValues ssdv = reader.getSortedSetDocValues("host.name");
        if (ssdv != null) {
            // host.name can only have one value and all documents must have a value.
            // host.name is primary sort, but sort direction is unknown, so check both ends.
            return ssdv.getValueCount() == 1 && firstAndLastDocumentsHaveValue(ssdv, reader.maxDoc());
        }
        if (sortField instanceof MultiValuedBinaryDocValuesSortField binarySortField) {
            BinaryDocValues bdv = reader.getBinaryDocValues("host.name");
            if (bdv == null) {
                return true;
            }
            // host.name is indexed with high-cardinality binary doc values (see KeywordFieldMapper#usesBinaryDocValues).
            // This segment is sorted by host.name, so it is a singleton iff its overall minimum and maximum value -
            // read off whichever endpoint holds them, depending on sort direction - are equal.
            int maxDoc = reader.maxDoc();
            int minValueDoc = sortField.getReverse() ? maxDoc - 1 : 0;
            int maxValueDoc = sortField.getReverse() ? 0 : maxDoc - 1;
            BinaryDocValuesFormat binaryFormat = binarySortField.binaryFormat();
            BytesRef min = decodeHostNameValueAt(reader, minValueDoc, false, binaryFormat);
            BytesRef max = decodeHostNameValueAt(reader, maxValueDoc, true, binaryFormat);
            return min != null && min.equals(max);
        }
        if (sortField instanceof BinarySortField) {
            // A plain BinarySortField sorts a single-valued host.name (multi_value: false), whose blob is the value itself.
            BinaryDocValues bdv = reader.getBinaryDocValues("host.name");
            if (bdv == null) {
                return true;
            }
            int maxDoc = reader.maxDoc();
            BytesRef first = rawHostNameValueAt(reader, 0);
            BytesRef last = rawHostNameValueAt(reader, maxDoc - 1);
            return first != null && first.equals(last);
        }
        // No doc values means host.name is absent, so it groups nothing. A type not handled above, such as numeric, cannot be optimized.
        FieldInfo info = reader.getFieldInfos().fieldInfo("host.name");
        return info == null || info.getDocValuesType() == DocValuesType.NONE;
    }

    /** The single-valued {@code host.name} stored at {@code doc}, or {@code null} if {@code doc} has none. */
    @Nullable
    private static BytesRef rawHostNameValueAt(LeafReader reader, int doc) throws IOException {
        BinaryDocValues bdv = reader.getBinaryDocValues("host.name");
        return bdv.advanceExact(doc) ? BytesRef.deepCopyOf(bdv.binaryValue()) : null;
    }

    /**
     * Decodes the minimum ({@code maxMode=false}) or maximum ({@code maxMode=true}) {@code host.name} value stored at
     * {@code doc}, reusing {@link MultiValuedBinaryDocValuesSortField#decodeExtreme} to extract sort keys from
     * whichever binary format the field uses. Returns {@code null} if {@code doc} has no value (e.g. all-null or
     * empty array).
     */
    @Nullable
    private static BytesRef decodeHostNameValueAt(LeafReader reader, int doc, boolean maxMode, BinaryDocValuesFormat binaryFormat)
        throws IOException {
        BinaryDocValues bdv = reader.getBinaryDocValues("host.name");
        if (bdv.advanceExact(doc) == false) {
            return null;
        }
        // A columnar payload carries its own count and writes no companion, so the lookup below finds nothing and
        // decodeExtreme ignores the count it yields.
        NumericDocValues counts = reader.getNumericDocValues(
            "host.name" + MultiValuedBinaryDocValuesField.SeparateCount.COUNT_FIELD_SUFFIX
        );
        long count = 1;
        if (counts != null && counts.advanceExact(doc)) {
            count = counts.longValue();
        }
        return MultiValuedBinaryDocValuesSortField.decodeExtreme(bdv.binaryValue(), count, maxMode, binaryFormat);
    }
}
