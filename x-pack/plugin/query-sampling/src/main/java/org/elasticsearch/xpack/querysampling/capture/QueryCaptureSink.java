/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.querysampling.capture;

import org.elasticsearch.action.search.SearchCaptureContext;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.common.Randomness;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.logging.activity.QueryCaptureContext;
import org.elasticsearch.common.logging.activity.QuerySink;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.sort.ScoreSortBuilder;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.search.vectors.KnnSearchBuilder;
import org.elasticsearch.search.vectors.VectorData;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xpack.querysampling.QuerySamplingSettings;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Captures a copy of eligible kNN searches on the coordinating node; the search itself proceeds unchanged. It is a sink of
 * the query interceptor, next to the query log, and has a switch of its own, so it works whether or not the log is enabled.
 * While it is enabled the interceptor hands it every completed search; it decides at once whether the search is eligible, and
 * only a search that is also chosen by the coin flip is copied.
 * Eligible: a single top-level {@code knn} with a literal float vector, and nothing that changes which documents are
 * searched (routing, any preference, PIT, scroll) or which hits come back or how they are ranked (an offset, no hits,
 * {@code search_after}, {@code terminate_after}, a minimum score, a post filter, collapsing, rescoring, boosts of indices,
 * a similarity threshold, a sort by a field, which leaves the hits without a score, or a sort by the lowest score first),
 * no fields that the request defines itself ({@code runtime_mappings}), which a filter could use but the capture does not keep,
 * and no remote indices, whose hits would not tell the clusters apart. An alias with a filter or a search routing narrows the
 * documents, so that the concrete indices do not say what was searched: such a search is not captured either. Searches from
 * another cluster are skipped, and so are answers that are partial: a timeout, a search that stopped early or shards that failed
 * would count as a low recall.
 * Vectors with more dimensions than a dense_vector field can have are skipped too. What is not looked at yet is document level
 * security: the same request of users who see other documents counts as one query.
 * <p>
 * The interceptor sees the request as it was received, before the search rewrites it, so a vector that is only known after the
 * rewrite (a query vector builder such as a {@code semantic_text} field, or a {@code knn} query inside {@code query}) is not
 * captured. Capturing those would need a hook after the rewrite.
 */
public final class QueryCaptureSink extends QuerySink<QueryCaptureContext> {

    private static final Logger logger = LogManager.getLogger(QueryCaptureSink.class);

    private static final int DEFAULT_SIZE = SearchService.DEFAULT_SIZE;

    private static final long NEVER = Long.MIN_VALUE;
    private static final long WARN_INTERVAL_MILLIS = TimeUnit.MINUTES.toMillis(1);

    private final Predicate<CapturedSearch> handoff;
    private final Supplier<Random> random;
    private final Function<SearchRequest, ResolvedIndices> indexResolver;
    private volatile boolean enabled;
    private volatile double captureRate;
    private final LongSupplier millis;
    private final AtomicLong lastWarning = new AtomicLong(NEVER);

    private final LongAdder knnSearches = new LongAdder();
    private final LongAdder captured = new LongAdder();

    /**
     * @param handoff         takes a capture and says whether it took it: it may drop one, for example when its queue is full
     * @param millis          a clock in milliseconds, to log a failure to capture at most once a minute
     * @param indexResolver   resolves the indices that a request searches, as the search does, and says whether an alias narrows them;
     *                        it runs for a search that is captured only. A search whose indices cannot be resolved, or that an alias
     *                        narrows, is not captured
     */
    public QueryCaptureSink(
        ClusterSettings clusterSettings,
        Predicate<CapturedSearch> handoff,
        LongSupplier millis,
        Function<SearchRequest, ResolvedIndices> indexResolver
    ) {
        this(clusterSettings, handoff, millis, Randomness::get, indexResolver);
    }

    /** {@code random} is for the benchmark: {@link Randomness#get()} does not work in a JVM that has the test framework but no test. */
    public QueryCaptureSink(
        ClusterSettings clusterSettings,
        Predicate<CapturedSearch> handoff,
        LongSupplier millis,
        Supplier<Random> random,
        Function<SearchRequest, ResolvedIndices> indexResolver
    ) {
        super(() -> "query sampling capture");
        this.handoff = handoff;
        this.random = random;
        this.indexResolver = indexResolver;
        this.millis = millis;
        clusterSettings.initializeAndWatch(QuerySamplingSettings.ENABLED, value -> this.enabled = value);
        clusterSettings.initializeAndWatch(QuerySamplingSettings.CAPTURE_RATE, value -> this.captureRate = value);
    }

    @Override
    public boolean isEnabled() {
        return enabled;
    }

    /**
     * Called for every completed query of every type (search, ES|QL, EQL, SQL) while the sink is enabled, so what is not a
     * kNN search that can be captured is dismissed first, before anything is counted or copied. Runs on the thread that
     * completes the query, before the response is passed on; the interceptor logs and swallows an exception, but this one
     * warns at most once a minute.
     */
    @Override
    public void accept(QueryCaptureContext context) {
        if (context instanceof SearchCaptureContext search) {
            acceptSearch(search);
        }
    }

    private void acceptSearch(SearchCaptureContext context) {
        // a parent task does not make a search internal: _msearch gives all its searches one; those from another cluster are skipped
        if (context.isFromRemote()) {
            return;
        }
        SearchRequest request = context.getRequest();
        KnnSearchBuilder knn = eligibleKnn(request);
        if (knn == null) {
            return;
        }
        knnSearches.increment();
        // read once: the draw and the rate recorded with the search must be the same value
        double rate = captureRate;
        if (random.get().nextDouble() >= rate) {
            return;
        }
        // a failure or a partial answer (shards that failed, a timeout, a search that stopped early) would count as a low recall
        SearchResponse response = context.getResponse();
        if (response == null || isPartial(response)) {
            return;
        }
        String[] indices = resolveIndices(request);
        if (indices == null) {
            return;
        }
        try {
            // counted only once it is handed on: a search that the handoff drops, or fails to take, is not captured
            if (handoff.test(captureResults(capture(context, indices, knn), response, rate))) {
                captured.increment();
            }
        } catch (Exception e) {
            warn("failed to capture kNN search", e);
        }
    }

    // Resolve index expressions to the list of concrete indices
    private String[] resolveIndices(SearchRequest request) {
        try {
            ResolvedIndices resolved = indexResolver.apply(request);
            if (resolved == null || resolved.concrete().length == 0) {
                return null;
            }
            // an alias with a filter or a search routing searches fewer documents than the index it points at, which the concrete
            // names do not say: the query would be merged with one of the index, and could not be replayed
            if (resolved.constrained()) {
                return null;
            }
            // the resolver returns an array of its own, which nothing else reads, so it is sorted in place
            String[] indices = resolved.concrete();
            Arrays.sort(indices);
            return indices;
        } catch (Exception e) {
            logger.debug("query sampling could not resolve the indices of a kNN search, so it is not captured", e);
            return null;
        }
    }

    private static boolean isPartial(SearchResponse response) {
        // isTerminatedEarly is null when the search was not asked to terminate early
        return response.isTimedOut() || response.getFailedShards() > 0 || Boolean.TRUE.equals(response.isTerminatedEarly());
    }

    // this runs for every captured search, so a failure that repeats must not fill the log
    private void warn(String message, Exception e) {
        long now = millis.getAsLong();
        long last = lastWarning.get();
        if ((last == NEVER || now - last >= WARN_INTERVAL_MILLIS) && lastWarning.compareAndSet(last, now)) {
            logger.warn(message + " (logged at most once a minute)", e);
        }
    }

    // the response is ref-counted, so what is needed is copied out of it
    private static CapturedSearch captureResults(CapturedQuery query, SearchResponse response, double rate) {
        SearchHit[] searchHits = response.getHits().getHits();
        List<CapturedSearch.Hit> hits = new ArrayList<>(searchHits.length);
        for (SearchHit hit : searchHits) {
            hits.add(new CapturedSearch.Hit(hit.getIndex(), hit.getId(), hit.getScore()));
        }
        return new CapturedSearch(query, hits, response.getTookInMillis(), rate);
    }

    public long knnSearches() {
        return knnSearches.sum();
    }

    public long captured() {
        return captured.sum();
    }

    private static KnnSearchBuilder eligibleKnn(SearchRequest request) {
        SearchSourceBuilder source = request.source();
        // a query alongside knn returns a mix that the knn section alone cannot replay
        if (source == null || source.knnSearch().size() != 1 || source.query() != null) {
            return null;
        }
        // a filter can use a field that the request defines; the capture does not keep those definitions, so two searches with
        // the same filter on another definition would count as one query, and neither could be searched again
        if (source.runtimeMappings().isEmpty() == false) {
            return null;
        }
        if (searchesOtherDocumentsThanTheIndicesHold(request)
            || returnsOtherHitsThanTheNearestK(source)
            || returnsOtherHitsThanTheBestScoredFirst(source)) {
            return null;
        }
        KnnSearchBuilder knn = source.knnSearch().get(0);
        VectorData vector = knn.getQueryVector();
        if (knn.getQueryVectorBuilder() != null || vector == null || vector.isFloat() == false) {
            return null;
        }
        // no mapping has more dimensions, so there is nothing to compare such a vector with, and it could only make the memory of
        // what is kept per vector length grow
        if (vector.floatVector().length > DenseVectorFieldMapper.MAX_DIMS_COUNT) {
            return null;
        }
        // with a similarity threshold the result count depends on the data, so an exact search of k does not match
        if (knn.getSimilarity() != null) {
            return null;
        }
        return knn;
    }

    // ground truth scans the request's indices, so searches over other documents (routing, any preference, which can
    // pick the shards or the copies of them, PIT, scroll) have nothing comparable
    private static boolean searchesOtherDocumentsThanTheIndicesHold(SearchRequest request) {
        return request.routing() != null
            || request.preference() != null
            || request.pointInTimeBuilder() != null
            || request.scroll() != null
            || searchesRemoteIndices(request);
    }

    // the hits of a cross-cluster search come from several clusters, and a hit says which index and document, not which cluster;
    // a loop and not a stream, as this runs for every kNN search and a stream allocates
    private static boolean searchesRemoteIndices(SearchRequest request) {
        for (String index : request.indices()) {
            if (RemoteClusterAware.isRemoteIndexName(index)) {
                return true;
            }
        }
        return false;
    }

    // sorted by a field, the hits have no score, which the samples are made of; sorted by score
    // in ascending order, they are the worst of the candidates, not the nearest ones
    private static boolean returnsOtherHitsThanTheBestScoredFirst(SearchSourceBuilder source) {
        return source.sorts() != null
            && source.sorts().stream().anyMatch(sort -> (sort instanceof ScoreSortBuilder && sort.order() == SortOrder.DESC) == false);
    }

    // recall compares the returned hits with the exact nearest ones, so hits that are offset, cut, collapsed, rescored or
    // ranked with boosts of indices are out, and so is a search that asks for no hits
    private static boolean returnsOtherHitsThanTheNearestK(SearchSourceBuilder source) {
        return source.from() > 0
            || source.size() == 0
            || source.searchAfter() != null
            || source.terminateAfter() > 0
            || (source.indexBoosts() != null && source.indexBoosts().isEmpty() == false)
            || source.minScore() != null
            || source.postFilter() != null
            || source.collapse() != null
            || (source.rescores() != null && source.rescores().isEmpty() == false);
    }

    // the exact search and the recall use min(k, size), e.g. the default size of 10 with a bigger k
    private static int hitsReturned(SearchSourceBuilder source, KnnSearchBuilder knn) {
        int size = source.size() < 0 ? DEFAULT_SIZE : source.size();
        return Math.min(knn.k(), size);
    }

    private static CapturedQuery capture(SearchCaptureContext context, String[] indices, KnnSearchBuilder knn) {
        SearchRequest request = context.getRequest();
        return new CapturedQuery(
            indices,
            knn.getField(),
            knn.getQueryVector().floatVector().clone(),
            knn.k(),
            hitsReturned(request.source(), knn),
            knn.getNumCands(),
            knn.getVisitPercentage(),
            knn.getRescoreVectorBuilder() == null ? null : knn.getRescoreVectorBuilder().oversample(),
            knn.getFilterQueries().stream().map(Strings::toString).toList(),
            context.getOpaqueId()
        );
    }
}
