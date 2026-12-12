/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.aggregations.bucket.terms;

import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.BooleanClause.Occur;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.join.ScoreMode;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.lucene.index.FilterableTermsEnum;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.BytesRefHash;
import org.elasticsearch.common.util.LongArray;
import org.elasticsearch.common.util.LongHash;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.query.NestedQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.TermQueryBuilder;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.aggregations.CardinalityUpperBound;
import org.elasticsearch.search.aggregations.bucket.terms.heuristic.SignificanceHeuristic;
import org.elasticsearch.search.aggregations.support.AggregationContext;
import org.elasticsearch.search.aggregations.support.SamplingContext;
import org.elasticsearch.search.internal.ContextIndexSearcher;

import java.io.IOException;

/**
 * Looks up values used for {@link SignificanceHeuristic}s.
 * <p>
 * With a background filter, looking up a term's frequency keeps a bit set of the filter's matches per segment. Those are charged to
 * the request circuit breaker until the lookup returned by {@link #bytesLookup} or {@link #longLookup} drops them with
 * {@link BackgroundFrequencies#releaseBackgroundFilterMatches} or is closed.
 */
class SignificanceLookup implements Releasable {
    /** The label that the bit sets of a background filter's matches are charged under. */
    static final String BREAKER_LABEL = "significant-terms-background";

    /**
     * Lookup of the background frequencies of one aggregator's terms.
     */
    interface BackgroundFrequencies extends Releasable {
        /**
         * Drops the bit sets of the background filter's matches and releases their charge. An aggregator calls this once it has looked
         * up the frequencies of all of its buckets, so that the bit sets are not held while its sub-aggregations are built, nor until it
         * is released. Frequencies looked up after this build them again.
         */
        void releaseBackgroundFilterMatches();
    }

    /**
     * Lookup frequencies for {@link BytesRef} terms.
     */
    interface BackgroundFrequencyForBytes extends BackgroundFrequencies {
        long freq(BytesRef term) throws IOException;
    }

    /**
     * Lookup frequencies for {@code long} terms.
     */
    interface BackgroundFrequencyForLong extends BackgroundFrequencies {
        long freq(long term) throws IOException;
    }

    private final AggregationContext context;
    private final MappedFieldType fieldType;
    private final DocValueFormat format;
    private final Query backgroundFilter;
    private final int supersetNumDocs;
    private TermsEnum termsEnum;
    /** What {@link #termsEnum} keeps of the background filter's matches, charged to the request circuit breaker. */
    private long backgroundFilterBytes;

    SignificanceLookup(
        AggregationContext context,
        SamplingContext samplingContext,
        MappedFieldType fieldType,
        DocValueFormat format,
        QueryBuilder backgroundFilter
    ) throws IOException {
        this.context = context;
        this.fieldType = fieldType;
        this.format = format;
        // If there is no provided background filter, but we are within a sampling context, our background docs need to take the sampling
        // context into account.
        // If there is a filter, that filter needs to take the sampling into account (if we are within a sampling context)
        Query backgroundQuery = backgroundFilter == null
            ? samplingContext.buildSamplingQueryIfNecessary(context).orElse(null)
            : samplingContext.buildQueryWithSampler(backgroundFilter, context);
        // Refilter to account for alias filters, if there are any.
        if (backgroundQuery == null) {
            Query matchAllDocsQuery = Queries.ALL_DOCS_INSTANCE;
            Query contextFiltered = context.filterQuery(matchAllDocsQuery);
            if (contextFiltered != matchAllDocsQuery) {
                this.backgroundFilter = contextFiltered;
            } else {
                this.backgroundFilter = null;
            }
        } else {
            this.backgroundFilter = context.filterQuery(backgroundQuery);
        }
        /*
         * We need to use a superset size that includes deleted docs or we
         * could end up blowing up with bad statistics that cause us to blow
         * up later on.
         */
        IndexSearcher searcher = context.searcher();
        supersetNumDocs = this.backgroundFilter == null ? searcher.getIndexReader().maxDoc() : searcher.count(this.backgroundFilter);
    }

    /**
     * Get the number of docs in the superset.
     */
    long supersetSize() {
        return supersetNumDocs;
    }

    /**
     * Get the background frequency of a {@link BytesRef} term.
     */
    BackgroundFrequencyForBytes bytesLookup(BigArrays bigArrays, CardinalityUpperBound cardinality) {
        if (cardinality == CardinalityUpperBound.ONE) {
            return new BackgroundFrequencyForBytes() {
                @Override
                public long freq(BytesRef term) throws IOException {
                    return getBackgroundFrequency(term);
                }

                @Override
                public void releaseBackgroundFilterMatches() {
                    SignificanceLookup.this.close();
                }

                @Override
                public void close() {
                    SignificanceLookup.this.close();
                }
            };
        }
        final BytesRefHash termToPosition = new BytesRefHash(1, bigArrays);
        boolean success = false;
        try {
            BackgroundFrequencyForBytes b = new BackgroundFrequencyForBytes() {
                private LongArray positionToFreq = bigArrays.newLongArray(1, false);

                @Override
                public long freq(BytesRef term) throws IOException {
                    long position = termToPosition.add(term);
                    if (position < 0) {
                        return positionToFreq.get(-1 - position);
                    }
                    long freq = getBackgroundFrequency(term);
                    positionToFreq = bigArrays.grow(positionToFreq, position + 1);
                    positionToFreq.set(position, freq);
                    return freq;
                }

                @Override
                public void releaseBackgroundFilterMatches() {
                    SignificanceLookup.this.close();
                }

                @Override
                public void close() {
                    Releasables.close(termToPosition, positionToFreq, SignificanceLookup.this);
                }
            };
            success = true;
            return b;
        } finally {
            if (success == false) {
                termToPosition.close();
            }
        }

    }

    /**
     * Get the background frequency of a {@link BytesRef} term.
     */
    private long getBackgroundFrequency(BytesRef term) throws IOException {
        return getBackgroundFrequency(context.buildQuery(makeBackgroundFrequencyQuery(format.format(term).toString())));
    }

    /**
     * Get the background frequency of a {@code long} term.
     */
    BackgroundFrequencyForLong longLookup(BigArrays bigArrays, CardinalityUpperBound cardinality) {
        if (cardinality == CardinalityUpperBound.ONE) {
            return new BackgroundFrequencyForLong() {
                @Override
                public long freq(long term) throws IOException {
                    return getBackgroundFrequency(term);
                }

                @Override
                public void releaseBackgroundFilterMatches() {
                    SignificanceLookup.this.close();
                }

                @Override
                public void close() {
                    SignificanceLookup.this.close();
                }
            };
        }
        final LongHash termToPosition = new LongHash(1, bigArrays);
        boolean success = false;
        try {
            BackgroundFrequencyForLong b = new BackgroundFrequencyForLong() {

                private LongArray positionToFreq = bigArrays.newLongArray(1, false);

                @Override
                public long freq(long term) throws IOException {
                    long position = termToPosition.add(term);
                    if (position < 0) {
                        return positionToFreq.get(-1 - position);
                    }
                    long freq = getBackgroundFrequency(term);
                    positionToFreq = bigArrays.grow(positionToFreq, position + 1);
                    positionToFreq.set(position, freq);
                    return freq;
                }

                @Override
                public void releaseBackgroundFilterMatches() {
                    SignificanceLookup.this.close();
                }

                @Override
                public void close() {
                    Releasables.close(termToPosition, positionToFreq, SignificanceLookup.this);
                }
            };
            success = true;
            return b;
        } finally {
            if (success == false) {
                termToPosition.close();
            }
        }
    }

    /**
     * Get the background frequency of a {@code long} term.
     */
    private long getBackgroundFrequency(long term) throws IOException {
        return getBackgroundFrequency(context.buildQuery(makeBackgroundFrequencyQuery(format.format(term).toString())));
    }

    private QueryBuilder makeBackgroundFrequencyQuery(String value) {
        QueryBuilder queryBuilder = new TermQueryBuilder(fieldType.name(), value);

        var nestedParentField = context.nestedLookup().getNestedParent(fieldType.name());
        if (nestedParentField != null) {
            queryBuilder = new NestedQueryBuilder(nestedParentField, queryBuilder, ScoreMode.Avg);
        }

        return queryBuilder;
    }

    private long getBackgroundFrequency(Query query) throws IOException {
        // Note that `getTermsEnum` takes into account the backgroundFilter, with already has the sampling query applied
        if (query instanceof TermQuery) {
            // for types that use the inverted index, we prefer using a terms
            // enum that will do a better job at reusing index inputs
            Term term = ((TermQuery) query).getTerm();
            TermsEnum termsEnum = getTermsEnum();
            if (termsEnum.seekExact(term.bytes())) {
                return termsEnum.docFreq();
            }
            return 0;
        }
        // otherwise do it the naive way
        if (backgroundFilter != null) {
            query = new BooleanQuery.Builder().add(query, Occur.FILTER).add(backgroundFilter, Occur.FILTER).build();
        }
        // use a brand new index searcher as we want to run this query on the current thread
        return new IndexSearcher(context.searcher().getIndexReader()).count(query);
    }

    private TermsEnum getTermsEnum() throws IOException {
        // TODO move this logic into the aggregators.
        if (termsEnum != null) {
            return termsEnum;
        }
        termsEnum = new FilterableTermsEnum(
            backgroundFilterSearcher(),
            fieldType.name(),
            PostingsEnum.NONE,
            backgroundFilter,
            this::chargeBackgroundFilterBytes
        );
        return termsEnum;
    }

    /**
     * A searcher that runs the background filter on the current thread and never caches. It shares the request circuit breaker of the
     * context's searcher, when that has one, so that the memory the filter's scorers allocate is charged.
     * <p>
     * The context's searcher itself is not used: frequencies are looked up while it finishes its own search, which it cannot nest
     * another search in, and it would cache and profile the filter's weight.
     */
    private IndexSearcher backgroundFilterSearcher() throws IOException {
        if (context.searcher() instanceof ContextIndexSearcher contextSearcher) {
            return contextSearcher.withQueryCache(null);
        }
        IndexSearcher searcher = new IndexSearcher(context.searcher().getIndexReader());
        searcher.setQueryCache(null);
        return searcher;
    }

    /** Charges {@code bytes} more for the bit sets of the background filter's matches, or returns what was reserved beyond their size. */
    private void chargeBackgroundFilterBytes(long bytes) {
        if (bytes > 0) {
            context.breaker().addEstimateBytesAndMaybeBreak(bytes, BREAKER_LABEL);
        } else {
            context.breaker().addWithoutBreaking(bytes, BREAKER_LABEL);
        }
        backgroundFilterBytes += bytes;
    }

    /**
     * Drops the bit sets of the background filter's matches and releases their charge. Can be called more than once, and frequencies
     * looked up after it build the bit sets again.
     */
    @Override
    public void close() {
        termsEnum = null;
        if (backgroundFilterBytes > 0) {
            context.breaker().addWithoutBreaking(-backgroundFilterBytes, BREAKER_LABEL);
            backgroundFilterBytes = 0;
        }
    }

}
