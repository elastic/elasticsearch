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
        this.alwaysMatchTailQuery = true;
    }

    /**
     * Enables the match tail optimization if {@code sort} has one key that is ascending on {@code @timestamp}, the index is sorted
     * by descending {@code @timestamp}, and the data stream timestamp mapper is enabled. The caller must check that the query matches
     * all documents and has no {@code search_after}. The tail is set before the first hit, so the caller must also check that the
     * collector does not filter or count hits.
     */
    public static void maybeMarkAsMatchTail(IndexSortConfig indexSortConfig, MappingLookup mappingLookup, @Nullable Sort sort) {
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
            source.setMatchTailQuery();
        }
    }

    /**
     * The first document of the tail of a segment that holds its {@code numHits} best hits, plus one, or {@code -1} if the segment
     * has to be read whole. Needs {@link #setMatchTailQuery}, a segment sorted by descending {@code @timestamp} and one value of
     * {@code field} in every document. The tail is longer by the number of deleted documents, so it holds enough live ones.
     */
    public int matchTailStart(LeafReaderContext context, String field, int numHits) throws IOException {
        if (alwaysMatchTailQuery == false
            || segmentSortedByDescTimestamp(context) == false
            || allDocsHaveExactlyOneValue(context, field) == false) {
            return -1;
        }
        return Math.max(0, context.reader().numDocs() - numHits - 1);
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
                        int start = matchTailStart(context, fieldname, numHits);
                        if (start < 0) {
                            return super.buildCompetitiveDISIBuilder(context);
                        }
                        int maxDoc = context.reader().maxDoc();
                        return new CompetitiveDISIBuilder(this) {
                            @Override
                            protected void setScorer(Scorable scorer) throws IOException {
                                // Jump to the tail now, not after the queue is full. A dense match-all scorer collects the whole segment in
                                // one call, so an update made during collection comes too late. The collector must not need to
                                // see every hit.
                                doUpdateCompetitiveIterator();
                            }

                            @Override
                            protected int docCount() {
                                return maxDoc; // missing values are never competitive
                            }

                            @Override
                            protected void doUpdateCompetitiveIterator() throws IOException {
                                this.competitiveIterator.update(DocIdSetIterator.range(start, maxDoc));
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
