/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.execution.search;

import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.MultiSearchRequest;
import org.elasticsearch.action.search.MultiSearchRequestBuilder;
import org.elasticsearch.action.search.MultiSearchResponse;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.query.IdsQueryBuilder;
import org.elasticsearch.index.store.DirectoryMetrics;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.crossproject.CrossProjectIndexResolutionValidator;
import org.elasticsearch.search.fetch.subphase.FetchSourceContext;
import org.elasticsearch.search.fetch.subphase.FieldAndFormat;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.eql.EqlIllegalArgumentException;
import org.elasticsearch.xpack.eql.session.EqlConfiguration;
import org.elasticsearch.xpack.eql.session.EqlSession;
import org.elasticsearch.xpack.eql.util.SearchHitUtils;
import org.elasticsearch.xpack.ql.util.StringUtils;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.function.Consumer;

import static org.elasticsearch.index.query.QueryBuilders.idsQuery;
import static org.elasticsearch.xpack.eql.execution.search.RuntimeUtils.multiSearchLogListener;
import static org.elasticsearch.xpack.eql.execution.search.RuntimeUtils.prepareRequest;
import static org.elasticsearch.xpack.eql.execution.search.RuntimeUtils.searchLogListener;
import static org.elasticsearch.xpack.eql.util.SearchHitUtils.addShardFailures;

public class BasicQueryClient implements QueryClient {

    private static final Logger log = RuntimeUtils.QUERY_LOG;

    final Consumer<DirectoryMetrics> directoryMetricsConsumer;
    final Consumer<SearchResponse.Clusters> clustersConsumer;
    final EqlConfiguration cfg;
    final Client client;
    final String[] indices;
    final List<FieldAndFormat> fetchFields;
    private final boolean allowPartialSearchResults;
    private final Map<String, ShardSearchFailure> fetchedShardFailures = new HashMap<>();
    private Releasable fetchCharge;

    public BasicQueryClient(EqlSession eqlSession) {
        this.directoryMetricsConsumer = eqlSession::accumulateDirectoryMetrics;
        this.clustersConsumer = eqlSession::recordSkippedClusters;
        this.cfg = eqlSession.configuration();
        this.client = eqlSession.client();
        this.indices = cfg.indices();
        this.fetchFields = cfg.fetchFields();
        this.allowPartialSearchResults = cfg.allowPartialSearchResults();
    }

    @Override
    public void query(QueryRequest request, ActionListener<SearchResponse> listener) {
        SearchSourceBuilder searchSource = request.searchSource();
        // set query timeout
        searchSource.timeout(cfg.requestTimeout());
        SearchRequest search = prepareRequest(searchSource, false, allowPartialSearchResults, indices);
        search(search, allowPartialSearchResults, searchLogListener(listener, log, allowPartialSearchResults, this::searchFailures));
    }

    protected void search(SearchRequest search, boolean allowPartialSearchResults, ActionListener<SearchResponse> listener) {
        if (cfg.isCancelled()) {
            listener.onFailure(new TaskCancelledException("cancelled"));
            return;
        }

        search.setCcsMinimizeRoundtrips(cfg.ccsMinimizeRoundtrips());
        if (log.isTraceEnabled()) {
            log.trace("About to execute query {} on {}", StringUtils.toString(search.source()), indices);
        }

        // PIT contains the options already, and _search won't accept them a second time
        if (usingPit() == false) {
            applyCrossProjectSearchOptions(search);
        }
        client.search(search, listener.delegateFailureAndWrap((delegate, response) -> {
            directoryMetricsConsumer.accept(response.getDirectoryMetrics());
            clustersConsumer.accept(response.getClusters());
            delegate.onResponse(response);
        }));
    }

    protected void search(MultiSearchRequest search, boolean allowPartialSearchResults, ActionListener<MultiSearchResponse> listener) {
        if (cfg.isCancelled()) {
            listener.onFailure(new TaskCancelledException("cancelled"));
            return;
        }

        for (SearchRequest request : search.requests()) {
            request.setCcsMinimizeRoundtrips(cfg.ccsMinimizeRoundtrips());
        }
        if (log.isTraceEnabled()) {
            StringJoiner sj = new StringJoiner("\n");
            for (SearchRequest request : search.requests()) {
                sj.add(StringUtils.toString(request.source()));
            }
            log.trace("About to execute multi-queries {} on {}", sj, indices);
        }
        // PIT contains the options already, and _search won't accept them a second time
        if (usingPit() == false && cfg.crossProjectEnabled()) {
            search.indicesOptions(CrossProjectIndexResolutionValidator.indicesOptionsForCrossProjectFanout(search.indicesOptions()));
        }
        ActionListener<MultiSearchResponse> downstream = multiSearchLogListener(
            listener,
            allowPartialSearchResults,
            log,
            this::searchFailures
        );
        client.multiSearch(search, downstream.delegateFailureAndWrap((delegate, response) -> {
            directoryMetricsConsumer.accept(response.mergeDirectoryMetrics());
            for (MultiSearchResponse.Item item : response.getResponses()) {
                if (item.isFailure() == false) {
                    clustersConsumer.accept(item.getResponse().getClusters());
                }
            }
            onMultiSearchResponse(search, response);
            delegate.onResponse(response);
        }));
    }

    // runs before a failed item, or a shard failure when partial results are not allowed, fails the multi-search
    protected void onMultiSearchResponse(MultiSearchRequest request, MultiSearchResponse response) {}

    @Override
    public void fetchHits(Iterable<List<HitReference>> refs, ActionListener<List<List<SearchHit>>> listener) {
        assert usesExternalPointInTime() == false : "the documents of an external point in time are referenced, not fetched";
        int innerListSize = 0;

        Map<String, IdsQueryBuilder> queries = new HashMap<>();

        // associate each reference with its positions inside the matrix
        final Map<HitReference, List<Integer>> referenceToPosition = new HashMap<>();
        int counter = 0;

        for (List<HitReference> list : refs) {
            innerListSize = list.size();
            for (HitReference ref : list) {
                // keep ids per index
                IdsQueryBuilder query = queries.computeIfAbsent(ref.index(), v -> idsQuery());
                query.addIds(ref.id());
                // save the ref position inside the matrix
                List<Integer> positions = referenceToPosition.computeIfAbsent(ref, v -> new ArrayList<>(1));
                positions.add(counter++);
            }
        }

        final int listSize = innerListSize;
        final int topListSize = counter / listSize;

        // pre-allocate the response matrix
        @SuppressWarnings({ "rawtypes", "unchecked" })
        List<SearchHit>[] hits = new List[topListSize];
        for (int i = 0; i < hits.length; i++) {
            hits[i] = Arrays.asList(new SearchHit[listSize]);
        }
        final List<List<SearchHit>> seq = Arrays.asList(hits);

        // create a multi-search
        MultiSearchRequestBuilder multiSearchBuilder = client.prepareMultiSearch();
        for (Map.Entry<String, IdsQueryBuilder> entry : queries.entrySet()) {
            IdsQueryBuilder idQuery = entry.getValue();
            SearchSourceBuilder builder = SearchSourceBuilder.searchSource()
                // make sure to fetch the whole source, unless the caller reads none
                .fetchSource(FetchSourceContext.of(cfg.fetchSource()))
                .trackTotalHits(false)
                .trackScores(false)
                .query(idQuery)
                // the default size is 10 so be sure to change it
                // NB:this is different from mget
                .size(idQuery.ids().size());
            if (fetchFields != null) {
                fetchFields.forEach(builder::fetchField);
            }
            if (cfg.runtimeMappings() != null) {
                builder.runtimeMappings(cfg.runtimeMappings());
            }

            SearchRequest search = prepareRequest(builder, false, allowPartialSearchResults, entry.getKey());
            multiSearchBuilder.add(search);
        }

        search(multiSearchBuilder.request(), allowPartialSearchResults, listener.delegateFailureAndWrap((delegate, r) -> {
            try {
                for (MultiSearchResponse.Item item : r.getResponses()) {
                    // check for failures
                    if (item.isFailure()) {
                        releaseMatrixHits(seq);
                        delegate.onFailure(item.getFailure());
                        return;
                    }
                    SearchResponse response = item.getResponse();
                    addShardFailures(fetchedShardFailures, searchFailures(response));
                    // otherwise proceed
                    // for each doc, find its reference and its position inside the matrix
                    for (SearchHit doc : response.getHits()) {
                        HitReference docRef = new HitReference(doc);
                        List<Integer> positions = referenceToPosition.get(docRef);
                        for (int pos : positions) {
                            doc.mustIncRef();
                            List<SearchHit> row = seq.get(pos / listSize);
                            int col = pos % listSize;
                            SearchHit previous = row.set(col, doc);
                            if (previous != null) {
                                previous.decRef();
                                throw new EqlIllegalArgumentException(
                                    "Overriding sequence match [{}] with [{}]",
                                    new HitReference(previous),
                                    docRef
                                );
                            }
                        }
                    }
                }
                if (cfg.keepFetchCharge()) {
                    assert fetchCharge == null : "the hits were already fetched";
                    MultiSearchResponse.Item[] items = r.getResponses();
                    Releasable[] charges = new Releasable[items.length];
                    for (int i = 0; i < items.length; i++) {
                        charges[i] = items[i].getResponse().transferCoordinatorFetchCharge();
                    }
                    fetchCharge = Releasables.wrap(charges);
                }
                delegate.onResponse(seq);
            } catch (RuntimeException e) {
                releaseMatrixHits(seq);
                throw e;
            }
        }));
    }

    @Override
    @Nullable
    public Releasable takeFetchCharge() {
        Releasable charge = fetchCharge;
        fetchCharge = null;
        return charge;
    }

    @Override
    public void close(ActionListener<Boolean> listener) {
        releaseFetchCharge();
        listener.onResponse(false);
    }

    final void releaseFetchCharge() {
        Releasables.closeExpectNoException(takeFetchCharge());
    }

    @Override
    public void multiQuery(List<SearchRequest> searches, ActionListener<MultiSearchResponse> listener) {
        MultiSearchRequestBuilder multiSearchBuilder = client.prepareMultiSearch();
        for (SearchRequest request : searches) {
            request.indices(indices);
            multiSearchBuilder.add(request);
        }
        search(multiSearchBuilder.request(), allowPartialSearchResults, listener);
    }

    @Override
    public List<ShardSearchFailure> fetchedShardFailures() {
        return List.copyOf(fetchedShardFailures.values());
    }

    @Override
    public List<ShardSearchFailure> searchFailures(SearchResponse response) {
        return cfg.crossProjectEnabled() ? SearchHitUtils.shardFailures(response) : response.getShardFailures();
    }

    protected boolean usingPit() {
        return false;
    }

    final String[] unresolvedIndices() {
        String[] original = cfg.originalIndices();
        if (original == null) {
            return indices;
        }
        // An empty index list is "all indices" for a search, and open-PIT rejects it as unspecified.
        if (original.length == 0) {
            return new String[] { Metadata.ALL };
        }
        return original.clone();
    }

    private void applyCrossProjectSearchOptions(SearchRequest search) {
        IndicesOptions options = cfg.indicesOptions();
        if (options != null && options.resolveCrossProjectIndexExpression()) {
            search.indices(unresolvedIndices());
            search.indicesOptions(options);
            String projectRouting = cfg.projectRouting();
            if (projectRouting != null) {
                search.setProjectRouting(projectRouting);
            }
        } else if (cfg.crossProjectEnabled()) {
            search.indicesOptions(CrossProjectIndexResolutionValidator.indicesOptionsForCrossProjectFanout(search.indicesOptions()));
        }
    }

    /**
     * Decrement refs for pooled hits stored in the matrix (after {@link SearchHit#mustIncRef()} in {@link #fetchHits}).
     */
    private static void releaseMatrixHits(List<List<SearchHit>> seq) {
        for (List<SearchHit> row : seq) {
            for (int i = 0; i < row.size(); i++) {
                SearchHit h = row.get(i);
                if (h != null) {
                    h.decRef();
                    row.set(i, null);
                }
            }
        }
    }
}
