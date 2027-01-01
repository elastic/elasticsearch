/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.query;

import org.apache.lucene.document.LongPoint;
import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.DocValuesSkipper;
import org.apache.lucene.index.FieldInfo;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.search.CollectionTerminatedException;
import org.apache.lucene.search.DocIdSet;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.DocIdStream;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.SortedNumericSelector;
import org.apache.lucene.search.SortedNumericSortField;
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.DocIdSetBuilder;
import org.apache.lucene.util.IntroSelector;
import org.apache.lucene.util.IntroSorter;
import org.apache.lucene.util.IntsRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.lucene.ShardContext;
import org.elasticsearch.compute.lucene.query.LuceneOperator.LuceneScorer;
import org.elasticsearch.compute.lucene.read.ComputeBlockLoaderFactory;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.ComputedKeySortField;
import org.elasticsearch.index.IndexSortParser;
import org.elasticsearch.index.IndexSortParser.NonDecreasingKey;
import org.elasticsearch.index.fielddata.fieldcomparator.LongValuesComparatorSource;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.NumberFieldMapper;
import org.elasticsearch.search.sort.FieldSortBuilder;
import org.elasticsearch.search.sort.SortAndFormats;
import org.elasticsearch.search.sort.SortBuilder;
import org.elasticsearch.search.sort.SortOrder;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.Optional;
import java.util.function.LongUnaryOperator;

/**
 * Collects the top N documents on one long or date field, a batch of matching documents at a time.
 * <p>
 *     The keys of the gathered documents are read in one call with the field's {@link BlockLoader}. The candidates are
 *     cut back to the best N when they outgrow the limit, which sets the bound that skips segments and the blocks of
 *     the field's {@link DocValuesSkipper}. A smaller key is better: a descending sort keeps the complement of the
 *     value. Documents without a value sort first or last as the sort says, a document with several values sorts by its
 *     smallest ascending and its largest descending, and ties go to the smaller doc id.
 * </p>
 * <p>
 *     When the query matches every document and the sort is ascending on a data stream's {@code @timestamp} in an index sorted
 *     descending, a segment is read from its tail, like Lucene's collector does.
 * </p>
 */
final class BatchedTopNCollector implements TopNCollector {
    /**
     * The matching documents read in one call.
     */
    static final int BATCH = 4096;
    /**
     * The documents a range of the scorer covers.
     */
    private static final int RANGE = 4096;

    private final ShardContext shardContext;
    private final CircuitBreaker breaker;
    private final ComputeBlockLoaderFactory loaderFactory;
    private final BlockLoader loader;
    private final MappedFieldType fieldType;
    private final String field;
    private final int limit;
    private final boolean ascending;
    private final boolean missingFirst;
    /**
     * The key of documents without a value.
     */
    private final long missingKey;
    @Nullable
    private final SharedBound shared;
    @Nullable
    private final DateFieldMapper.Resolution resolution;
    private final boolean hasPoints;

    /**
     * The candidates: keys and shard doc ids, cut back to the best {@link #limit} at {@link #compactAt}.
     */
    private long[] keys;
    private int[] docs;
    private final int compactAt;
    private int size;
    /**
     * The bytes of {@link #keys}, {@link #docs} and {@link #batch} charged to the breaker.
     */
    private long reservedBytes;
    /**
     * Whether {@link #boundKey} and {@link #boundDoc} hold the N-th best candidate.
     */
    private boolean hasBound;
    private long boundKey;
    private int boundDoc;

    /**
     * The gathered documents whose keys aren't read yet.
     */
    private int[] batch;
    private int batchSize;
    /**
     * Receives the documents of a {@link DocIdStream} before they are appended to {@link #batch}.
     */
    @Nullable
    private int[] streamDocs;
    private final BatchDocs batchDocs = new BatchDocs();
    private final KeyBuilder keyBuilder = new KeyBuilder();
    private final LeafCollector leafCollector = new LeafCollector() {
        @Override
        public void setScorer(Scorable scorer) {}

        @Override
        public void collect(int doc) {
            if (batchSize == batch.length) {
                batch = grow(batch, batchSize + 1);
            }
            batch[batchSize++] = doc;
            if (leafSortedOnKey && scorerMatches + batchSize >= limit) {
                // The rest of the slice sorts after the first N documents it matched
                throw new CollectionTerminatedException();
            }
        }

        @Override
        public void collect(DocIdStream stream) throws IOException {
            if (streamDocs == null) {
                charge(intsBytes(RANGE));
                streamDocs = new int[RANGE];
            }
            while (stream.mayHaveRemaining()) {
                int count = stream.intoArray(streamDocs);
                if (count == 0) {
                    break;
                }
                if (batchSize + count > batch.length) {
                    batch = grow(batch, batchSize + count);
                }
                System.arraycopy(streamDocs, 0, batch, batchSize, count);
                batchSize += count;
                if (leafSortedOnKey && scorerMatches + batchSize >= limit) {
                    // The rest of the slice sorts after the first N documents it matched
                    batchSize = (int) (limit - scorerMatches);
                    throw new CollectionTerminatedException();
                }
            }
        }

        @Override
        public DocIdSetIterator competitiveIterator() throws IOException {
            return competitiveDocs == null ? null : competitiveDocs.iterator();
        }
    };

    private LuceneScorer scorer;
    private LeafReaderContext leaf;
    /**
     * Reads only the tail of a segment that holds the top N, or {@code null}.
     */
    @Nullable
    private final LongValuesComparatorSource matchTail;
    /**
     * The first document of the tail of {@link #leaf}, or zero.
     */
    private int tailStart;
    @Nullable
    private BlockLoader.ColumnAtATimeReader reader;
    /**
     * Whether the leaf is sorted on the same key in the same order, so its first N matching documents beat the rest.
     */
    private boolean leafSortedOnKey;
    /**
     * The key the leaf is sorted on first if a slice can stop on it, or {@code null}.
     */
    @Nullable
    private LongUnaryOperator leafKey;
    /**
     * The smallest value {@link #leafKey} never decreases from.
     */
    private long leafKeyFrom;
    /**
     * Whether the rest of the slice sorts after the bound on {@link #leafKey}.
     */
    private boolean pastBound;
    /**
     * The matching documents the current scorer found.
     */
    private long scorerMatches;
    @Nullable
    private BlockSkipper blockSkipper;
    /**
     * The points of the field in the current leaf, or {@code null} if they don't prune it.
     */
    @Nullable
    private PointValues points;
    /**
     * The documents of the leaf whose value can beat {@link #competitiveBound}, or {@code null} for all of them.
     */
    @Nullable
    private DocIdSet competitiveDocs;
    private long competitiveBytes;
    private long competitiveCost;
    private long competitiveBound;
    private boolean hasCompetitiveBound;
    /**
     * The times the bound changed since the leaf started, and the count at which the competitive documents are updated next.
     */
    private long boundChanges;
    private long nextCompetitiveUpdate;

    private final Selector selector = new Selector();
    private final Sorter sorter = new Sorter();

    /**
     * Whether this collector supports the sort of a query.
     */
    static boolean supports(ShardContext shardContext, List<SortBuilder<?>> sorts, boolean needsScore) {
        if (needsScore || sorts.size() != 1 || (sorts.getFirst() instanceof FieldSortBuilder) == false) {
            return false;
        }
        FieldSortBuilder sort = (FieldSortBuilder) sorts.getFirst();
        if (sort.getNestedSort() != null || sort.sortMode() != null || sort.getNumericType() != null) {
            return false;
        }
        if (sort.missing() != null && "_first".equals(sort.missing()) == false && "_last".equals(sort.missing()) == false) {
            return false;
        }
        MappedFieldType fieldType = shardContext.fieldType(sort.getFieldName());
        if (fieldType == null || fieldType.hasDocValues() == false) {
            return false;
        }
        return fieldType instanceof DateFieldMapper.DateFieldType
            || (fieldType instanceof NumberFieldMapper.NumberFieldType number && number.numberType() == NumberFieldMapper.NumberType.LONG);
    }

    BatchedTopNCollector(
        ShardContext shardContext,
        DriverContext driverContext,
        List<SortBuilder<?>> sorts,
        int limit,
        @Nullable SharedBound shared,
        boolean matchesAllDocs
    ) throws IOException {
        assert supports(shardContext, sorts, false);
        FieldSortBuilder sort = (FieldSortBuilder) sorts.getFirst();
        MappedFieldType fieldType = shardContext.fieldType(sort.getFieldName());
        this.shardContext = shardContext;
        this.breaker = driverContext.breaker();
        this.fieldType = fieldType;
        this.field = fieldType.name();
        this.limit = limit;
        this.ascending = sort.order() == SortOrder.ASC;
        // Without a missing value, documents without a value sort last
        this.missingFirst = "_first".equals(sort.missing());
        this.missingKey = missingFirst ? Long.MIN_VALUE : Long.MAX_VALUE;
        this.shared = shared;
        this.matchTail = matchesAllDocs ? matchTail(shardContext, sorts) : null;
        this.resolution = shared != null && fieldType instanceof DateFieldMapper.DateFieldType date ? date.resolution() : null;
        this.hasPoints = fieldType.indexType().hasPoints();
        // Compacting soon after the top N fills keeps the bound tight
        this.compactAt = limit + Math.max(1, limit / 8);
        this.loader = shardContext.blockLoader(
            sort.getFieldName(),
            false,
            MappedFieldType.FieldExtractPreference.DOC_VALUES,
            null,
            null,
            ByteSizeValue.ZERO,
            ByteSizeValue.ZERO
        );
        this.loaderFactory = new ComputeBlockLoaderFactory(driverContext.blockFactory()) {
            @Override
            public BlockLoader.LongBuilder longsFromDocValues(int expectedCount) {
                return keyBuilder.take() ? keyBuilder : super.longsFromDocValues(expectedCount);
            }

            @Override
            public BlockLoader.LongBuilder longs(int expectedCount) {
                return keyBuilder.take() ? keyBuilder : super.longs(expectedCount);
            }

            @Override
            public BlockLoader.SingletonLongBuilder singletonLongs(int expectedCount) {
                return keyBuilder.take() ? keyBuilder : super.singletonLongs(expectedCount);
            }
        };
        int initial = Math.min(limit, BATCH + RANGE);
        charge(longsBytes(limit) + intsBytes(limit) + intsBytes(initial));
        this.keys = new long[limit];
        this.docs = new int[limit];
        this.batch = new int[initial];
    }

    @Override
    public ShardContext shardContext() {
        return shardContext;
    }

    @Override
    public void collect(LuceneScorer scorer) throws IOException {
        if (scorer != this.scorer) {
            flush();
            startScorer(scorer);
            if (scorer.isDone()) {
                return;
            }
        }
        int numDocs = skipBlocks(scorer);
        if (points != null) {
            updateCompetitiveDocs();
        }
        if (scorer.isDone() == false) {
            try {
                scorer.scoreNextRange(leafCollector, leaf.reader().getLiveDocs(), numDocs);
            } catch (CollectionTerminatedException e) {
                scorer.markAsDone();
            }
        }
        if (batchSize >= BATCH || scorer.isDone() || batchCanChangeBound()) {
            flush();
            if (pastBound || (leafSortedOnKey && scorerMatches >= limit)) {
                scorer.markAsDone();
            }
        }
    }

    /**
     * Whether the gathered documents are enough to set or tighten the bound, or to end a slice sorted on the key.
     */
    private boolean batchCanChangeBound() {
        if (size + batchSize >= (hasBound ? compactAt : limit)) {
            return true;
        }
        return leafSortedOnKey && scorerMatches + batchSize >= limit;
    }

    private void startScorer(LuceneScorer scorer) throws IOException {
        this.scorer = scorer;
        this.scorerMatches = 0;
        this.blockSkipper = null;
        this.pastBound = false;
        if (scorer.leafReaderContext() != leaf) {
            Releasables.close(reader);
            reader = null;
            leaf = scorer.leafReaderContext();
            leafSortedOnKey = sortedOnKey(leaf.reader());
            NonDecreasingKey nonDecreasing = leafSortedOnKey ? null : nonDecreasingKey(leaf.reader());
            leafKey = nonDecreasing == null ? null : nonDecreasing.key();
            leafKeyFrom = nonDecreasing == null ? Long.MIN_VALUE : nonDecreasing.from();
            points = pruningPoints(leaf.reader());
            tailStart = matchTail == null ? 0 : Math.max(0, matchTail.matchTailStart(leaf, field, limit));
            releaseCompetitiveDocs();
            competitiveCost = leaf.reader().maxDoc();
            hasCompetitiveBound = false;
            boundChanges = 0;
            nextCompetitiveUpdate = 1;
        }
        scorer.skipTo(tailStart);
        Long bound = effectiveBoundKey();
        if (bound != null && cannotBeatBound(leaf.reader(), bound)) {
            scorer.markAsDone();
        }
    }

    /**
     * The comparator source of the sort if the query, which matches every document, only needs the tail of a segment for it, or
     * {@code null}. The same sort that Lucene's collectors use decides.
     */
    @Nullable
    private static LongValuesComparatorSource matchTail(ShardContext shardContext, List<SortBuilder<?>> sorts) throws IOException {
        Optional<SortAndFormats> sort = shardContext.buildSort(sorts, true);
        if (sort.isPresent() && sort.get().sort.getSort().length == 1) {
            if (sort.get().sort.getSort()[0].getComparatorSource() instanceof LongValuesComparatorSource source
                && source.isMatchTailQuery()) {
                return source;
            }
        }
        return null;
    }

    /**
     * Reads the keys of the gathered documents and keeps those that can beat the bound.
     */
    private void flush() throws IOException {
        if (batchSize == 0) {
            return;
        }
        scorerMatches += batchSize;
        if (reader == null || reader.canReuse(batch[0]) == false) {
            Releasables.close(reader);
            reader = null;
            var newReader = loader.columnAtATimeReader(leaf);
            if (newReader == null) {
                throw new IllegalStateException("field [" + field + "] can't be read a column at a time");
            }
            reader = newReader.apply(breaker);
        }
        batchDocs.count = batchSize;
        Long effectiveKey = effectiveBoundKey();
        boolean bounded = effectiveKey != null;
        long bound = bounded ? effectiveKey : 0;
        int tieDoc = bounded ? tieDoc(effectiveKey) : Integer.MAX_VALUE;
        int docBase = leaf.docBase;
        if (size + batchSize > keys.length) {
            growCandidates(size + batchSize);
        }
        int lastValueCount;
        long lastValue;
        keyBuilder.arm(bounded, bound, tieDoc, docBase);
        try (BlockLoader.Block block = reader.read(loaderFactory, batchDocs, 0, false)) {
            if (block == keyBuilder) {
                assert keyBuilder.position == batchSize;
                lastValueCount = keyBuilder.valueCount;
                lastValue = keyBuilder.value;
            } else {
                LongBlock values = (LongBlock) block;
                for (int i = 0; i < batchSize; i++) {
                    long key = key(values, i);
                    int doc = docBase + batch[i];
                    if (bounded == false || key < bound || (key == bound && doc < tieDoc)) {
                        keys[size] = key;
                        docs[size] = doc;
                        size++;
                    }
                }
                lastValueCount = values.getValueCount(batchSize - 1);
                lastValue = lastValueCount == 1 ? values.getLong(values.getFirstValueIndex(batchSize - 1)) : 0;
            }
        } finally {
            keyBuilder.disarm();
        }
        batchSize = 0;
        if (size >= compactAt || (this.hasBound == false && size >= limit)) {
            compact();
        }
        if (leafKey != null) {
            Long compacted = effectiveBoundKey();
            pastBound = compacted != null && pastBound(lastValueCount, lastValue, compacted);
        }
    }

    /**
     * Whether a document with {@code valueCount} values, the first being {@code value}, and the rest of its slice sort after
     * the bound on {@link #leafKey}.
     */
    private boolean pastBound(int valueCount, long value, long bound) {
        // Documents without a value sort with the extreme values, which aren't a bound
        if (bound == Long.MIN_VALUE || bound == Long.MAX_VALUE) {
            return false;
        }
        if (valueCount == 0) {
            // Documents without a value sort last, after the bound
            return missingFirst == false;
        }
        if (valueCount > 1) {
            // Documents with several values have no key and sort first
            return false;
        }
        long boundValue = value(bound);
        if (boundValue < leafKeyFrom) {
            return false;
        }
        long key = leafKey.applyAsLong(value);
        long boundKey = leafKey.applyAsLong(boundValue);
        return ascending ? key > boundKey : key < boundKey;
    }

    /**
     * The key of {@code field} if {@code indexSort} leads with a computed key of it that never decreases and orders like the
     * query, or {@code null}.
     */
    @Nullable
    private static NonDecreasingKey nonDecreasingKey(
        ShardContext shardContext,
        @Nullable Sort indexSort,
        String field,
        boolean ascending,
        boolean missingFirst
    ) {
        if (indexSort == null || (indexSort.getSort()[0] instanceof ComputedKeySortField) == false) {
            return null;
        }
        ComputedKeySortField first = (ComputedKeySortField) indexSort.getSort()[0];
        if (first.getReverse() == ascending || first.nullsFirst() != missingFirst) {
            return null;
        }
        IndexSortParser parser = IndexSortParser.get();
        return parser == null ? null : parser.nonDecreasingKey(first.getField(), field, shardContext::fieldType);
    }

    /**
     * The key the leaf is sorted on first if it never decreases over the values of the leaf and sorts like the query,
     * documents without a value included, or {@code null}.
     */
    @Nullable
    private NonDecreasingKey nonDecreasingKey(LeafReader reader) throws IOException {
        NonDecreasingKey key = nonDecreasingKey(shardContext, reader.getMetaData().sort(), field, ascending, missingFirst);
        if (key == null) {
            return null;
        }
        FieldInfo info = reader.getFieldInfos().fieldInfo(field);
        if (info == null) {
            return key;
        }
        if (key.from() != Long.MIN_VALUE) {
            Long min = minValue(reader);
            if (min == null || min < key.from()) {
                return null;
            }
        }
        if (missingFirst) {
            return key;
        }
        // Documents with several values have no key and sort last, but may beat the bound
        return switch (info.getDocValuesType()) {
            case NUMERIC -> key;
            case SORTED_NUMERIC -> DocValues.unwrapSingleton(DocValues.getSortedNumeric(reader, field)) == null ? null : key;
            case NONE, BINARY, SORTED, SORTED_SET -> null;
        };
    }

    private void charge(long bytes) {
        breaker.addEstimateBytesAndMaybeBreak(bytes, "esql batched topn");
        reservedBytes += bytes;
    }

    private void release(long bytes) {
        breaker.addWithoutBreaking(-bytes);
        reservedBytes -= bytes;
    }

    private int[] grow(int[] array, int minSize) {
        int length = Math.min(BATCH + RANGE, Math.max(minSize, 2 * array.length));
        charge(intsBytes(length));
        int[] grown = ArrayUtil.growExact(array, length);
        release(intsBytes(array.length));
        return grown;
    }

    private void growCandidates(int minSize) {
        int length = Math.min(compactAt + BATCH + RANGE, Math.max(minSize, 2 * keys.length));
        charge(longsBytes(length) + intsBytes(length));
        long[] grownKeys = ArrayUtil.growExact(keys, length);
        int[] grownDocs = ArrayUtil.growExact(docs, length);
        release(longsBytes(keys.length) + intsBytes(docs.length));
        keys = grownKeys;
        docs = grownDocs;
    }

    private static long longsBytes(int length) {
        return RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) length * Long.BYTES);
    }

    private static long intsBytes(int length) {
        return RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) length * Integer.BYTES);
    }

    private long key(LongBlock values, int position) {
        int count = values.getValueCount(position);
        if (count == 0) {
            return missingKey;
        }
        int first = values.getFirstValueIndex(position);
        long value = values.getLong(first);
        // A descending sort reads the largest value, an ascending one the smallest
        for (int v = 1; v < count; v++) {
            long other = values.getLong(first + v);
            value = ascending ? Math.min(value, other) : Math.max(value, other);
        }
        return ascending ? value : ~value;
    }

    /**
     * Cuts the candidates back to the best {@link #limit} and sets the bound to the worst of them.
     */
    private void compact() {
        selector.select(0, size, limit - 1);
        size = limit;
        hasBound = true;
        boundKey = keys[limit - 1];
        boundDoc = docs[limit - 1];
        offerBound();
    }

    /**
     * The best of this collector's bound and the bound shared with the other drivers, as a key, or {@code null} if there is none.
     */
    @Nullable
    private Long effectiveBoundKey() {
        Long shared = sharedBoundKey();
        if (hasBound == false) {
            return shared;
        }
        return shared == null ? boundKey : Math.min(boundKey, shared);
    }

    /**
     * The first doc id that can't beat the effective bound when it ties with it. Documents that tie with this collector's own
     * bound and come after its doc lose to the best {@link #limit} candidates. A tie with the shared bound can still win.
     */
    private int tieDoc(long effectiveKey) {
        return hasBound && effectiveKey == boundKey ? boundDoc : Integer.MAX_VALUE;
    }

    /**
     * The value that a document the scorer has yet to reach has to hit, inclusive, to beat the effective bound. A document that
     * ties with the bound loses when it comes after {@link #tieDoc}, except at the ends of the range, where a bound can't be moved.
     */
    private long leafBound(long effectiveKey) {
        long bound = value(effectiveKey);
        boolean tiesLose = hasBound && effectiveKey == boundKey && boundDoc < (long) leaf.docBase + scorer.position();
        if (tiesLose == false || bound == Long.MIN_VALUE || bound == Long.MAX_VALUE) {
            return bound;
        }
        return ascending ? bound - 1 : bound + 1;
    }

    @Nullable
    private Long sharedBoundKey() {
        if (resolution == null) {
            return null;
        }
        Long value = shared.bound(resolution);
        return value == null ? null : ascending ? value : ~value;
    }

    private void offerBound() {
        if (resolution != null) {
            shared.offer(resolution, value(boundKey));
        }
    }

    private long value(long key) {
        return ascending ? key : ~key;
    }

    /**
     * Skips the blocks of the field's skipper that can't beat the bound and returns the documents to score next.
     */
    private int skipBlocks(LuceneScorer scorer) throws IOException {
        Long effectiveKey = effectiveBoundKey();
        if (effectiveKey == null) {
            return RANGE;
        }
        long bound = leafBound(effectiveKey);
        if (blockSkipper == null || blockSkipper.matches(scorer) == false) {
            blockSkipper = new BlockSkipper(scorer, field, missingFirst);
        }
        return blockSkipper.skipBeyond(ascending, bound, RANGE);
    }

    /**
     * The points of the field in a leaf if the field has no skipper and documents without a value can't beat a bound.
     */
    @Nullable
    private PointValues pruningPoints(LeafReader reader) throws IOException {
        if (hasPoints == false || reader.getDocValuesSkipper(field) != null) {
            return null;
        }
        PointValues values = reader.getPointValues(field);
        if (values == null || (missingFirst && values.getDocCount() != reader.maxDoc())) {
            return null;
        }
        return values;
    }

    /**
     * Narrows the leaf to the documents that can beat the bound when the points keep at most an eighth of them, like
     * Lucene's numeric comparators.
     */
    private void updateCompetitiveDocs() throws IOException {
        Long effectiveKey = effectiveBoundKey();
        if (effectiveKey == null) {
            return;
        }
        long bound = leafBound(effectiveKey);
        if (hasCompetitiveBound && bound == competitiveBound) {
            return;
        }
        // Walking the points costs more than the documents it saves when the bound tightens on every range, so each update waits
        // for twice as many changes as the last
        if (++boundChanges < nextCompetitiveUpdate) {
            return;
        }
        nextCompetitiveUpdate = 2 * boundChanges;
        hasCompetitiveBound = true;
        competitiveBound = bound;
        long min = ascending ? Long.MIN_VALUE : bound;
        long max = ascending ? bound : Long.MAX_VALUE;
        DocIdSetBuilder builder = new DocIdSetBuilder(leaf.reader().maxDoc());
        PointValues.IntersectVisitor visitor = new PointValues.IntersectVisitor() {
            private DocIdSetBuilder.BulkAdder adder;

            @Override
            public void grow(int count) {
                adder = builder.grow(count);
            }

            @Override
            public void visit(int docID) {
                adder.add(docID);
            }

            @Override
            public void visit(int docID, byte[] packedValue) {
                long value = LongPoint.decodeDimension(packedValue, 0);
                if (value >= min && value <= max) {
                    adder.add(docID);
                }
            }

            @Override
            public void visit(DocIdSetIterator iterator) throws IOException {
                adder.add(iterator);
            }

            @Override
            public void visit(IntsRef ref) {
                adder.add(ref);
            }

            @Override
            public PointValues.Relation compare(byte[] minPackedValue, byte[] maxPackedValue) {
                long cellMin = LongPoint.decodeDimension(minPackedValue, 0);
                long cellMax = LongPoint.decodeDimension(maxPackedValue, 0);
                if (cellMin > max || cellMax < min) {
                    return PointValues.Relation.CELL_OUTSIDE_QUERY;
                }
                if (cellMin < min || cellMax > max) {
                    return PointValues.Relation.CELL_CROSSES_QUERY;
                }
                return PointValues.Relation.CELL_INSIDE_QUERY;
            }
        };
        if (PointValues.isEstimatedPointCountGreaterThanOrEqualTo(visitor, points.getPointTree(), competitiveCost >>> 3)) {
            return;
        }
        points.intersect(visitor);
        DocIdSet docs = builder.build();
        long bytes = docs.ramBytesUsed();
        charge(bytes);
        releaseCompetitiveDocs();
        competitiveDocs = docs;
        competitiveBytes = bytes;
        competitiveCost = docs.iterator().cost();
    }

    private void releaseCompetitiveDocs() {
        competitiveDocs = null;
        release(competitiveBytes);
        competitiveBytes = 0;
    }

    /**
     * Whether no document of the segment can beat the bound.
     */
    private boolean cannotBeatBound(LeafReader reader, long effectiveKey) throws IOException {
        if (reader.getFieldInfos().fieldInfo(field) == null) {
            // No document has a value
            return missingFirst == false;
        }
        long[] range = FieldValueRange.of(reader, fieldType, missingFirst);
        return range != null && SharedSortBound.canSkip(ascending, range[0], range[1], leafBound(effectiveKey));
    }

    /**
     * The smallest value of the field in the segment, or {@code null} if it is unknown.
     */
    @Nullable
    private Long minValue(LeafReader reader) throws IOException {
        DocValuesSkipper skipper = reader.getDocValuesSkipper(field);
        if (skipper != null) {
            return skipper.minValue();
        }
        PointValues points = hasPoints ? reader.getPointValues(field) : null;
        return points == null ? null : LongPoint.decodeDimension(points.getMinPackedValue(), 0);
    }

    /**
     * Whether the segment is sorted first on the key, in the same order and with documents without a value in the same place.
     */
    private boolean sortedOnKey(LeafReader reader) throws IOException {
        Sort indexSort = reader.getMetaData().sort();
        if (indexSort == null || (indexSort.getSort()[0] instanceof SortedNumericSortField) == false) {
            return false;
        }
        SortedNumericSortField first = (SortedNumericSortField) indexSort.getSort()[0];
        if (first.getField().equals(field) == false || first.getNumericType() != SortField.Type.LONG) {
            return false;
        }
        if (first.getReverse() == ascending) {
            return false;
        }
        // The index sort reads the largest value when descending and the smallest when ascending, like the query
        if (first.getSelector() != (ascending ? SortedNumericSelector.Type.MIN : SortedNumericSelector.Type.MAX)) {
            return false;
        }
        DocValuesSkipper skipper = reader.getDocValuesSkipper(field);
        if (skipper != null && skipper.docCount() == reader.maxDoc()) {
            return true;
        }
        return first.getMissingValue() instanceof Long missing && missing == value(missingKey);
    }

    @Override
    public Hits hits() {
        try {
            flush();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        sorter.sort(0, size);
        int count = Math.min(size, limit);
        int[] result = new int[count];
        System.arraycopy(docs, 0, result, 0, count);
        return new Hits(result, null);
    }

    @Override
    public void close() {
        Releasables.close(reader, loaderFactory, () -> release(reservedBytes));
    }

    private int compare(int i, int j) {
        int cmp = Long.compare(keys[i], keys[j]);
        return cmp != 0 ? cmp : Integer.compare(docs[i], docs[j]);
    }

    private void swap(int i, int j) {
        long key = keys[i];
        keys[i] = keys[j];
        keys[j] = key;
        int doc = docs[i];
        docs[i] = docs[j];
        docs[j] = doc;
    }

    private final class Selector extends IntroSelector {
        private long pivotKey;
        private int pivotDoc;

        @Override
        protected void setPivot(int i) {
            pivotKey = keys[i];
            pivotDoc = docs[i];
        }

        @Override
        protected int comparePivot(int j) {
            int cmp = Long.compare(pivotKey, keys[j]);
            return cmp != 0 ? cmp : Integer.compare(pivotDoc, docs[j]);
        }

        @Override
        protected void swap(int i, int j) {
            BatchedTopNCollector.this.swap(i, j);
        }

        @Override
        protected int compare(int i, int j) {
            return BatchedTopNCollector.this.compare(i, j);
        }
    }

    private final class Sorter extends IntroSorter {
        private long pivotKey;
        private int pivotDoc;

        @Override
        protected void setPivot(int i) {
            pivotKey = keys[i];
            pivotDoc = docs[i];
        }

        @Override
        protected int comparePivot(int j) {
            int cmp = Long.compare(pivotKey, keys[j]);
            return cmp != 0 ? cmp : Integer.compare(pivotDoc, docs[j]);
        }

        @Override
        protected void swap(int i, int j) {
            BatchedTopNCollector.this.swap(i, j);
        }

        @Override
        protected int compare(int i, int j) {
            return BatchedTopNCollector.this.compare(i, j);
        }
    }

    /**
     * Keeps the keys of the batch that can beat the bound as the {@link BlockLoader} reads them, instead of building a block.
     * Serves one read of {@link #flush} at a time; the factory builds blocks for any other read.
     */
    private final class KeyBuilder implements BlockLoader.LongBuilder, BlockLoader.SingletonLongBuilder, BlockLoader.Block {
        private boolean armed;
        private boolean taken;
        private boolean bounded;
        private long bound;
        private int tieDoc;
        private int docBase;
        /**
         * The position of the next document of the batch.
         */
        private int position;
        private boolean inEntry;
        /**
         * The number of values of the current or last document, and its first value.
         */
        private int valueCount;
        private long value;
        private long best;

        void arm(boolean bounded, long bound, int tieDoc, int docBase) {
            this.armed = true;
            this.bounded = bounded;
            this.bound = bound;
            this.tieDoc = tieDoc;
            this.docBase = docBase;
        }

        void disarm() {
            armed = false;
            taken = false;
        }

        boolean take() {
            if (armed == false || taken) {
                return false;
            }
            taken = true;
            position = 0;
            inEntry = false;
            return true;
        }

        @Override
        public KeyBuilder appendLong(long v) {
            if (inEntry) {
                if (valueCount == 0) {
                    value = v;
                    best = v;
                } else {
                    best = ascending ? Math.min(best, v) : Math.max(best, v);
                }
                valueCount++;
            } else {
                valueCount = 1;
                value = v;
                add(ascending ? v : ~v);
            }
            return this;
        }

        @Override
        public KeyBuilder appendLongs(long[] values, int from, int length) {
            for (int i = from; i < from + length; i++) {
                appendLong(values[i]);
            }
            return this;
        }

        @Override
        public KeyBuilder appendNull() {
            valueCount = 0;
            add(missingKey);
            return this;
        }

        @Override
        public KeyBuilder beginPositionEntry() {
            inEntry = true;
            valueCount = 0;
            return this;
        }

        @Override
        public KeyBuilder endPositionEntry() {
            inEntry = false;
            add(ascending ? best : ~best);
            return this;
        }

        private void add(long key) {
            int doc = docBase + batch[position];
            if (bounded == false || key < bound || (key == bound && doc < tieDoc)) {
                keys[size] = key;
                docs[size] = doc;
                size++;
            }
            position++;
        }

        @Override
        public KeyBuilder build() {
            return this;
        }

        @Override
        public void close() {}
    }

    /**
     * The gathered documents of the current batch, in increasing order.
     */
    private final class BatchDocs implements BlockLoader.Docs {
        private int count;

        @Override
        public int count() {
            return count;
        }

        @Override
        public int get(int i) {
            return batch[i];
        }

        @Override
        public boolean mayContainDuplicates() {
            return false;
        }
    }
}
