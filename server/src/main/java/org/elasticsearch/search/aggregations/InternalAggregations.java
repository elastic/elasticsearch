/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.search.aggregations;

import org.apache.lucene.util.Accountable;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.CountingStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteable;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.search.SearchHits;
import org.elasticsearch.search.aggregations.metrics.InternalTopHits;
import org.elasticsearch.search.aggregations.pipeline.PipelineAggregator;
import org.elasticsearch.search.aggregations.pipeline.SiblingPipelineAggregator;
import org.elasticsearch.search.aggregations.support.AggregationPath;
import org.elasticsearch.search.aggregations.support.SamplingContext;
import org.elasticsearch.search.sort.SortValue;
import org.elasticsearch.xcontent.ToXContentFragment;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

import static java.util.Collections.unmodifiableMap;

/**
 * Represents a set of {@link InternalAggregation}s
 */
public final class InternalAggregations implements Iterable<InternalAggregation>, ToXContentFragment, Writeable {

    public static final String AGGREGATIONS_FIELD = "aggregations";

    public static final InternalAggregations EMPTY = new InternalAggregations(List.of());
    private final List<InternalAggregation> aggregations;
    private Map<String, InternalAggregation> aggregationsAsMap;

    /**
     * Constructs a new aggregation.
     */
    private InternalAggregations(List<InternalAggregation> aggregations) {
        this.aggregations = aggregations;
        if (aggregations.isEmpty()) {
            aggregationsAsMap = Map.of();
        }
    }

    /**
     * Iterates over the {@link InternalAggregation}s.
     */
    @Override
    public Iterator<InternalAggregation> iterator() {
        return aggregations.iterator();
    }

    /**
     * The list of {@link InternalAggregation}s.
     */
    public List<InternalAggregation> asList() {
        return aggregations;
    }

    private Map<String, InternalAggregation> asMap() {
        var res = aggregationsAsMap;
        if (res == null) {
            Map<String, InternalAggregation> newAggregationsAsMap = Maps.newMapWithExpectedSize(aggregations.size());
            for (InternalAggregation aggregation : aggregations) {
                newAggregationsAsMap.put(aggregation.getName(), aggregation);
            }
            res = this.aggregationsAsMap = unmodifiableMap(newAggregationsAsMap);
        }
        return res;
    }

    /**
     * Returns the aggregation that is associated with the specified name.
     */
    @SuppressWarnings("unchecked")
    public <A extends InternalAggregation> A get(String name) {
        return (A) asMap().get(name);
    }

    @Override
    public boolean equals(Object obj) {
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        return aggregations.equals(((InternalAggregations) obj).aggregations);
    }

    @Override
    public int hashCode() {
        return Objects.hash(getClass(), aggregations);
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        if (aggregations.isEmpty()) {
            return builder;
        }
        builder.startObject(AGGREGATIONS_FIELD);
        toXContentInternal(builder, params);
        return builder.endObject();
    }

    /**
     * Directly write all the aggregations without their bounding object. Used by sub-aggregations (non top level aggs)
     */
    public XContentBuilder toXContentInternal(XContentBuilder builder, Params params) throws IOException {
        for (InternalAggregation aggregation : aggregations) {
            aggregation.toXContent(builder, params);
        }
        return builder;
    }

    public static InternalAggregations from(InternalAggregation aggregation) {
        return new InternalAggregations(List.of(aggregation));
    }

    public static InternalAggregations from(List<InternalAggregation> aggregations) {
        if (aggregations.isEmpty()) {
            return EMPTY;
        }
        if (aggregations.size() == 1) {
            return from(aggregations.getFirst());
        }
        return new InternalAggregations(aggregations);
    }

    public static InternalAggregations append(InternalAggregations aggs, InternalAggregation toAppend) {
        if (aggs.aggregations.isEmpty()) {
            return from(toAppend);
        }
        return new InternalAggregations(CollectionUtils.appendToCopyNoNullElements(aggs.aggregations, toAppend));
    }

    public static InternalAggregations readFrom(StreamInput in) throws IOException {
        return from(in.readNamedWriteableCollectionAsList(InternalAggregation.class));
    }

    /**
     * Appends SearchHits from all top_hits aggregations in the tree to the given collection.
     * Does not take a reference; use on the shard where top_hits were already registered with
     * {@link org.elasticsearch.search.query.QuerySearchResult#registerTopHitsForRelease}.
     */
    public static void addTopHitsToReleaseList(InternalAggregations aggs, Collection<SearchHits> out) {
        addTopHitsToReleaseList(aggs, out, false);
    }

    /**
     * Appends SearchHits from all top_hits aggregations in the tree to the given collection.
     * When {@code takeRef} is true, takes a reference for each so the collection owner can decRef on release
     * (use when the tree was expanded from the wire / reduce context).
     */
    public static void addTopHitsToReleaseList(InternalAggregations aggs, Collection<SearchHits> out, boolean takeRef) {
        if (aggs == null) {
            return;
        }
        addTopHitsToReleaseListImpl(aggs, out, takeRef);
    }

    private static void addTopHitsToReleaseListImpl(InternalAggregations aggs, Collection<SearchHits> out, boolean takeRef) {
        for (InternalAggregation agg : aggs.asList()) {
            if (agg instanceof InternalTopHits topHits) {
                SearchHits h = topHits.getHits();
                if (takeRef) {
                    h.incRef();
                }
                out.add(h);
            }
            agg.forEachBucket(sub -> addTopHitsToReleaseListImpl(sub, out, takeRef));
        }
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeNamedWriteableCollection(getInternalAggregations());
    }

    /**
     * The heap each aggregation and bucket takes beyond its serialized bytes, for object headers, references and the key and
     * sub-aggregation objects. The estimate is 0.9x to 1.3x the heap of terms and histogram trees whose buckets have a metric
     * sub-aggregation, and up to 2.3x over without one, since those buckets share one empty list.
     */
    static final long OBJECT_OVERHEAD_BYTES = 80;

    /**
     * Estimates the heap these aggregations take once deserialized or built in memory, such as when reduced, to charge a circuit breaker
     * while they are held. Their serialized size alone is several times smaller, since most of the heap of a tree of small buckets is
     * object overhead. Each bucket writes the list of its sub-aggregations, so the lists count the buckets.
     *
     * <p>Aggregations whose heap is not proportional to their serialized size, such as the arrays of a t-digest, implement
     * {@link Accountable}, and their {@link Accountable#ramBytesUsed()} is used when it is larger. Cardinality aggregations don't, so the
     * estimate is 0.6x to 0.8x of their heap.
     */
    public long estimateHeapBytes() {
        return estimateHeapBytesUpTo(Long.MAX_VALUE).bytes();
    }

    /**
     * What {@link #estimateHeapBytesUpTo} counted. If it {@code stopped}, the aggregations take more than {@code bytes}, which are over
     * the limit. Otherwise {@code bytes} is the whole estimate, which can be over the limit too.
     */
    public record HeapEstimate(long bytes, boolean stopped) {}

    /**
     * Like {@link #estimateHeapBytes()}, but stops counting at the first aggregation or list of sub-aggregations that takes the estimate
     * over {@code limit}. Buckets that share their sub-aggregations are still counted one by one, so the whole estimate of a result
     * that takes little heap can take minutes. A caller that rejects every result over {@code limit} doesn't need it.
     */
    public HeapEstimate estimateHeapBytesUpTo(long limit) {
        ObjectCountingStreamOutput out = new ObjectCountingStreamOutput(limit);
        boolean stopped = false;
        try (out) {
            out.setTransportVersion(TransportVersion.current());
            writeTo(out);
        } catch (OverLimitException e) {
            stopped = true;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return new HeapEstimate(out.estimate(), stopped);
    }

    /**
     * Ends the write of an estimate that is over its limit. It is always caught, so it has no stack trace.
     */
    private static final class OverLimitException extends RuntimeException {
        private static final OverLimitException INSTANCE = new OverLimitException();

        private OverLimitException() {
            super(null, null, false, false);
        }
    }

    /**
     * Counts the aggregations and lists of sub-aggregations written to it, and the heap that {@link Accountable} aggregations hold beyond
     * their serialized form.
     */
    private static final class ObjectCountingStreamOutput extends CountingStreamOutput {
        private final long limit;
        private long objects;
        private long stateBytes;

        private ObjectCountingStreamOutput(long limit) {
            this.limit = limit;
        }

        private long estimate() {
            return position() + OBJECT_OVERHEAD_BYTES * objects + stateBytes;
        }

        private void countObject() {
            objects++;
            if (estimate() > limit) {
                throw OverLimitException.INSTANCE;
            }
        }

        @Override
        public void writeNamedWriteable(NamedWriteable namedWriteable) throws IOException {
            if (namedWriteable instanceof InternalAggregation aggregation) {
                countObject();
                long before = position();
                super.writeNamedWriteable(namedWriteable);
                if (aggregation instanceof Accountable accountable) {
                    stateBytes += Math.max(0L, accountable.ramBytesUsed() - (position() - before) - OBJECT_OVERHEAD_BYTES);
                }
            } else {
                super.writeNamedWriteable(namedWriteable);
            }
        }

        @Override
        public void writeNamedWriteableCollection(Collection<? extends NamedWriteable> list) throws IOException {
            countObject();
            super.writeNamedWriteableCollection(list);
        }
    }

    /**
     * Make a mutable copy of the aggregation results.
     */
    public List<InternalAggregation> copyResults() {
        return new ArrayList<>(getInternalAggregations());
    }

    private List<InternalAggregation> getInternalAggregations() {
        return aggregations;
    }

    /**
     * Get value to use when sorting by a descendant of the aggregation containing this.
     */
    public SortValue sortValue(AggregationPath.PathElement head, Iterator<AggregationPath.PathElement> tail) {
        InternalAggregation aggregation = get(head.name());
        if (aggregation == null) {
            throw new IllegalArgumentException("Cannot find aggregation named [" + head.name() + "]");
        }
        if (tail.hasNext()) {
            return aggregation.sortValue(tail.next(), tail);
        }
        // We can sort by either the `[value]` or `.value`
        return aggregation.sortValue(Optional.ofNullable(head.key()).orElse(head.metric()));
    }

    /**
     * Equivalent to {@link #topLevelReduce(List, AggregationReduceContext)} but it takes an iterator and a count.
     *
     * @param count the number of elements {@code aggs} yields. It picks the reduce path and is the input size each reducer gets,
     *              which the terms reducer uses to decide whether to reset the doc count error. Too high a count can fail the
     *              reduce or keep an error that should be reset. Too low a count can leave elements out or give the reducers
     *              the wrong size.
     */
    public static InternalAggregations topLevelReduce(Iterator<InternalAggregations> aggs, int count, AggregationReduceContext context) {
        if (count == 0) {
            assert aggs.hasNext() == false : "count is 0 but the iterator has aggregations";
            return null;
        }
        final InternalAggregations reduced;
        if (count == 1) {
            assert aggs.hasNext() : "count is 1 but the iterator has 0 aggregations";
            reduced = reduce(aggs.next(), context);
            assert aggs.hasNext() == false : "count is 1 but the iterator has more aggregations";
        } else {
            reduced = reduce(aggs, count, context);
        }
        return maybeExecuteFinalReduce(context, reduced);
    }

    private static InternalAggregations maybeExecuteFinalReduce(AggregationReduceContext context, InternalAggregations reduced) {
        if (reduced == null) {
            return null;
        }
        if (context.isFinalReduce()) {
            List<InternalAggregation> reducedInternalAggs = reduced.getInternalAggregations()
                .stream()
                .map(agg -> agg.reducePipelines(agg, context, context.pipelineTreeRoot().subTree(agg.getName())))
                .collect(Collectors.toCollection(ArrayList::new));

            for (PipelineAggregator pipelineAggregator : context.pipelineTreeRoot().aggregators()) {
                SiblingPipelineAggregator sib = (SiblingPipelineAggregator) pipelineAggregator;
                InternalAggregation newAgg = sib.doReduce(from(reducedInternalAggs), context);
                reducedInternalAggs.add(newAgg);
            }
            return from(reducedInternalAggs);
        }
        return reduced;
    }

    /**
     * Begin the reduction process.  This should be the entry point for the "first" reduction, e.g. called by
     * SearchPhaseController or anywhere else that wants to initiate a reduction.  It _should not_ be called
     * as an intermediate reduction step (e.g. in the middle of an aggregation tree).
     *
     * This method first reduces the aggregations, and if it is the final reduce, then reduce the pipeline
     * aggregations (both embedded parent/sibling as well as top-level sibling pipelines)
     */
    public static InternalAggregations topLevelReduce(List<InternalAggregations> aggregationsList, AggregationReduceContext context) {
        return maybeExecuteFinalReduce(context, reduce(aggregationsList, context));
    }

    /**
     * Reduces the given list of aggregations as well as the top-level pipeline aggregators extracted from the first
     * {@link InternalAggregations} object found in the list.
     * Note that pipeline aggregations _are not_ reduced by this method.  Pipelines are handled
     * separately by {@link InternalAggregations#topLevelReduce(List, AggregationReduceContext)}
     */
    public static InternalAggregations reduce(List<InternalAggregations> aggregationsList, AggregationReduceContext context) {
        if (aggregationsList.isEmpty()) {
            return null;
        }
        // handle special case when there is just one aggregation
        if (aggregationsList.size() == 1) {
            return reduce(aggregationsList.getFirst(), context);
        }
        // general case
        try (AggregatorsReducer reducer = new AggregatorsReducer(aggregationsList.get(0), context, aggregationsList.size())) {
            for (InternalAggregations aggregations : aggregationsList) {
                reducer.accept(aggregations);
            }
            return reducer.get();
        }
    }

    private static InternalAggregations reduce(Iterator<InternalAggregations> aggsIterator, int count, AggregationReduceContext context) {
        // general case
        assert aggsIterator.hasNext() : "count is " + count + " but the iterator has 0 aggregations";
        var first = aggsIterator.next();
        try (AggregatorsReducer reducer = new AggregatorsReducer(first, context, count)) {
            reducer.accept(first);
            int accepted = 1;
            while (aggsIterator.hasNext()) {
                reducer.accept(aggsIterator.next());
                accepted++;
            }
            assert accepted == count : "count is " + count + " but the iterator has " + accepted + " aggregations";
            return reducer.get();
        }
    }

    public static InternalAggregations reduce(InternalAggregations aggregations, AggregationReduceContext context) {
        final List<InternalAggregation> internalAggregations = aggregations.asList();
        int size = internalAggregations.size();
        if (size == 0) {
            return EMPTY;
        }
        boolean noneReduced = true;
        final List<InternalAggregation> reduced = new ArrayList<>(size);
        for (int i = 0; i < size; i++) {
            InternalAggregation aggregation = internalAggregations.get(i);
            if (aggregation.mustReduceOnSingleInternalAgg()) {
                noneReduced = false;
                try (AggregatorReducer aggregatorReducer = aggregation.getReducer(context.forAgg(aggregation.getName()), 1)) {
                    aggregatorReducer.accept(aggregation);
                    reduced.add(aggregatorReducer.get());
                }
            } else {
                reduced.add(aggregation);
            }
        }
        return noneReduced ? aggregations : from(reduced);
    }

    /**
     * Finalizes the sampling for all the internal aggregations
     * @param samplingContext the sampling context
     * @return the finalized aggregations
     */
    public static InternalAggregations finalizeSampling(InternalAggregations internalAggregations, SamplingContext samplingContext) {
        return from(
            internalAggregations.aggregations.stream().map(agg -> agg.finalizeSampling(samplingContext)).collect(Collectors.toList())
        );
    }
}
