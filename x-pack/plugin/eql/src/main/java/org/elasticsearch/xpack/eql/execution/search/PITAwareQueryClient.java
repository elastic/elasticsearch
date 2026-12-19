/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.eql.execution.search;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.search.ClosePointInTimeRequest;
import org.elasticsearch.action.search.ClosePointInTimeResponse;
import org.elasticsearch.action.search.MultiSearchRequest;
import org.elasticsearch.action.search.MultiSearchResponse;
import org.elasticsearch.action.search.OpenPointInTimeRequest;
import org.elasticsearch.action.search.SearchContextId;
import org.elasticsearch.action.search.SearchRequest;
import org.elasticsearch.action.search.SearchResponse;
import org.elasticsearch.action.search.ShardSearchFailure;
import org.elasticsearch.action.search.TransportClosePointInTimeAction;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.get.GetResult;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.search.SearchShardTarget;
import org.elasticsearch.search.builder.PointInTimeBuilder;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.query.SearchTimeoutException;
import org.elasticsearch.xpack.eql.EqlIllegalArgumentException;
import org.elasticsearch.xpack.eql.action.EqlClusterShards;
import org.elasticsearch.xpack.eql.action.ExternalPointInTime;
import org.elasticsearch.xpack.eql.session.EqlSession;
import org.elasticsearch.xpack.eql.util.SearchHitUtils;
import org.elasticsearch.xpack.ql.index.IndexResolver;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

import static org.elasticsearch.action.ActionListener.wrap;
import static org.elasticsearch.index.query.QueryBuilders.termQuery;
import static org.elasticsearch.index.query.QueryBuilders.termsQuery;
import static org.elasticsearch.xpack.ql.util.ActionListeners.map;

/**
 * Extension of basic query, adding Point-in-Time awareness.
 * Opens a point-in-time, uses it for all queries and closes it when disposed,
 * freeing consumer from doing any special management for it.
 */

// NB: cannot simplify the template further since client has different request/response types and different methods between
// search and multi-search hence the code repetition
public class PITAwareQueryClient extends BasicQueryClient {

    private BytesReference pitId;
    private List<ShardSearchFailure> pitFailures = List.of();
    private final TimeValue keepAlive;
    private final QueryBuilder filter;
    private final ExternalPointInTime externalPit;
    @Nullable
    private final QueryBuilder externalIndexFilter;
    private List<EqlClusterShards> clusterShards = List.of();
    private Map<String, Set<String>> pitUnavailableShards = Map.of();

    public PITAwareQueryClient(EqlSession eqlSession) {
        super(eqlSession);
        this.keepAlive = eqlSession.configuration().requestTimeout();
        this.filter = eqlSession.configuration().filter();
        this.externalPit = eqlSession.configuration().externalPointInTime();
        if (externalPit != null) {
            pitId = externalPit.id();
            externalIndexFilter = indexFilter(externalPit);
        } else {
            externalIndexFilter = null;
        }
    }

    // the resolved indices, as the pattern's expressions each match on their own: an exclusion such as -logs-old excludes nothing
    @Nullable
    static QueryBuilder indexFilter(ExternalPointInTime pit) {
        if (pit.indices() == null) {
            throw new EqlIllegalArgumentException("the indices of an external point in time search must be resolved before it runs");
        }
        String[] pitIndices = SearchContextId.decodeIndices(pit.id());
        List<String> searched = new ArrayList<>(pitIndices.length);
        for (String index : pitIndices) {
            if (pit.indices().contains(index)) {
                searched.add(index);
            }
        }
        if (searched.size() == pitIndices.length) {
            return null;
        }
        return searched.size() == 1 ? termQuery(GetResult._INDEX, searched.get(0)) : termsQuery(GetResult._INDEX, searched);
    }

    @Override
    protected void search(SearchRequest search, boolean allowPartialSearchResults, ActionListener<SearchResponse> listener) {
        // no pitId, ask for one
        if (pitId == null) {
            openPIT(listener, () -> searchWithPIT(search, listener, allowPartialSearchResults), allowPartialSearchResults);
        } else {
            searchWithPIT(search, listener, allowPartialSearchResults);
        }
    }

    private void searchWithPIT(SearchRequest request, ActionListener<SearchResponse> listener, boolean allowPartialSearchResults) {
        makeRequestPITCompatible(request);
        // get the pid on each response
        super.search(request, allowPartialSearchResults, pitListener(r -> updatePitId(sentPitId(request), r.pointInTimeId()), listener));
    }

    @Override
    protected void search(MultiSearchRequest search, boolean allowPartialSearchResults, ActionListener<MultiSearchResponse> listener) {
        // no pitId, ask for one
        if (pitId == null) {
            openPIT(listener, () -> searchWithPIT(search, allowPartialSearchResults, listener), allowPartialSearchResults);
        } else {
            searchWithPIT(search, allowPartialSearchResults, listener);
        }
    }

    private void searchWithPIT(MultiSearchRequest search, boolean allowPartialSearchResults, ActionListener<MultiSearchResponse> listener) {
        for (SearchRequest request : search.requests()) {
            makeRequestPITCompatible(request);
        }
        super.search(search, allowPartialSearchResults, pitListener(r -> {}, listener));
    }

    @Override
    protected void onMultiSearchResponse(MultiSearchRequest request, MultiSearchResponse response) {
        MultiSearchResponse.Item[] items = response.getResponses();
        for (int i = 0; i < items.length; i++) {
            if (items[i].isFailure() == false) {
                updatePitId(sentPitId(request.requests().get(i)), items[i].getResponse().pointInTimeId());
            }
        }
    }

    private static BytesReference sentPitId(SearchRequest request) {
        return request.source().pointInTimeBuilder().getEncodedId();
    }

    // a multi-search's items each re-encode only the shards they searched: when several move shards, the last id wins
    private void updatePitId(BytesReference sent, BytesReference received) {
        if (received == null || received.equals(sent) || received.equals(pitId)) {
            return;
        }
        pitId = received;
        if (externalPit != null) {
            externalPit.idConsumer().accept(received);
        }
    }

    private void makeRequestPITCompatible(SearchRequest request) {
        request.indicesOptions(SearchRequest.DEFAULT_INDICES_OPTIONS);
        SearchSourceBuilder source = request.source();
        // don't increase the keep alive
        source.pointInTimeBuilder(new PointInTimeBuilder(pitId));
        // move the indices from the search request to a index filter - see #63132
        String[] indices = request.indices();
        if (externalPit != null) {
            request.indices(Strings.EMPTY_ARRAY);
            if (externalIndexFilter != null) {
                // core would also fail on the shards of other indices; EQL's listeners enforce partial results on searchFailures
                request.allowPartialSearchResults(true);
                RuntimeUtils.combineFilters(source, externalIndexFilter);
            }
        } else if (CollectionUtils.isEmpty(indices) == false) {
            request.indices(Strings.EMPTY_ARRAY);
            QueryBuilder indexQuery = indices.length == 1 ? termQuery(GetResult._INDEX, indices[0]) : termsQuery(GetResult._INDEX, indices);
            RuntimeUtils.combineFilters(source, indexQuery);
        }
    }

    // listener handing the extraction of new PIT and closing in case of exceptions
    private <Response> ActionListener<Response> pitListener(Consumer<Response> pitIdUpdater, ActionListener<Response> listener) {
        return wrap(r -> {
            // get pid
            pitIdUpdater.accept(r);
            listener.onResponse(r);
        },
            // always close PIT in case of exceptions
            e -> {
                listener.onFailure(e);
                if (pitId != null && cfg.isCancelled() == false) {
                    // ignore any success/failure to avoid obfuscating the response
                    close(ActionListener.noop());
                }
            }
        );
    }

    private <Response> void openPIT(ActionListener<Response> listener, Runnable runnable, boolean allowPartialSearchResults) {
        // Fan-out clears resolveCrossProjectIndexExpression(), and already-rewritten indices fail a second resolution. Send the original
        // pattern with the caller's options; the open-PIT transport fans out after it resolves.
        IndicesOptions requestOptions = cfg.indicesOptions();
        boolean crossProject = requestOptions != null && requestOptions.resolveCrossProjectIndexExpression();
        IndicesOptions indicesOptions = crossProject ? requestOptions : IndexResolver.FIELD_CAPS_INDICES_OPTIONS;
        String[] pitIndices = crossProject ? unresolvedIndices() : indices;
        OpenPointInTimeRequest request = new OpenPointInTimeRequest(pitIndices).indicesOptions(indicesOptions)
            .keepAlive(keepAlive)
            .allowPartialSearchResults(allowPartialSearchResults);
        String projectRouting = cfg.projectRouting();
        if (crossProject && projectRouting != null) {
            request.projectRouting(projectRouting);
        }
        // Opening a PIT cannot see request runtime mappings. Only apply the filter here if it can be evaluated with index mappings.
        if (cfg.runtimeMappings() == null || cfg.runtimeMappings().isEmpty()) {
            request.indexFilter(filter);
        }

        client.execute(TransportOpenPointInTimeAction.TYPE, request, listener.delegateFailureAndWrap((l, r) -> {
            pitId = r.getPointInTimeId();
            // A remote skipped while opening the point in time is left out of it, so no later search reports it.
            clustersConsumer.accept(r.getClusters());
            try {
                clusterShards = EqlClusterShards.from(r);
                pitUnavailableShards = r.getFailedShards() == 0 ? Map.of() : SearchContextId.unavailableShardIds(pitId);
                pitFailures = cfg.crossProjectEnabled() ? SearchHitUtils.skippedClusterFailures(r.getClusters()) : List.of();
                if (allowPartialSearchResults == false && pitFailures.isEmpty() == false) {
                    ShardSearchFailure failure = pitFailures.getFirst();
                    throw new EqlIllegalArgumentException(failure.reason(), failure.getCause());
                }
            } catch (Exception e) {
                close(ActionListener.noop());
                l.onFailure(e);
                return;
            }
            runnable.run();
        }));
    }

    @Override
    public List<EqlClusterShards> clusterShards() {
        return clusterShards;
    }

    @Override
    public Map<String, Set<String>> pitUnavailableShards() {
        return pitUnavailableShards;
    }

    @Override
    public void close(ActionListener<Boolean> listener) {
        releaseFetchCharge();
        if (externalPit != null) {
            listener.onResponse(false);
            return;
        }
        // the pitId could be null as a consequence of a failure on openPIT
        if (pitId != null) {
            client.execute(
                TransportClosePointInTimeAction.TYPE,
                new ClosePointInTimeRequest(pitId),
                map(listener, ClosePointInTimeResponse::isSucceeded)
            );
            pitId = null;
        }
    }

    @Override
    protected boolean usingPit() {
        return true;
    }

    @Override
    public boolean usesExternalPointInTime() {
        return externalPit != null;
    }

    @Override
    public List<ShardSearchFailure> searchFailures(SearchResponse response) {
        List<ShardSearchFailure> failures = super.searchFailures(response);
        if (externalPit != null) {
            // a search reaches every shard of the point in time, also those of indices outside EQL's pattern
            List<ShardSearchFailure> searched = new ArrayList<>(failures.size());
            for (ShardSearchFailure failure : failures) {
                SearchShardTarget shard = failure.shard();
                if (shard == null || shard.getShardId() == null || externalPit.indices().contains(shard.getShardId().getIndexName())) {
                    searched.add(failure);
                }
            }
            if (externalIndexFilter != null && cfg.allowPartialSearchResults() == false && response.isTimedOut()) {
                searched.add(new ShardSearchFailure(new SearchTimeoutException(null, "Time exceeded")));
            }
            return searched;
        }
        if (pitFailures.isEmpty()) {
            return failures;
        }
        List<ShardSearchFailure> combined = new ArrayList<>(pitFailures);
        combined.addAll(failures);
        return combined;
    }
}
