/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.apache.lucene.search.TotalHits;
import org.elasticsearch.common.logging.activity.ActivityLogProducer;
import org.elasticsearch.common.logging.activity.QueryLogMessage;
import org.elasticsearch.common.logging.activity.QueryLogging;
import org.elasticsearch.index.ActionLoggingFields;
import org.elasticsearch.xcontent.ToXContent;

import java.util.Arrays;
import java.util.Optional;

public class SearchLogProducer extends ActivityLogProducer<SearchCaptureContext> {

    public static final String[] NEVER_MATCH = new String[] { "*", "-*" };
    private static final String HAS_AGGREGATIONS = "has_aggregations";
    private static final String SEARCH_HITS = "total_count";
    private static final String SEARCH_HITS_GTE = "total_count_partial";
    /**
     * Whether the search came from another cluster, as one cluster's part of a cross-cluster search.
     */
    private static final String IS_REMOTE = "is_remote";

    public static final String QUERY_FIELD_HAS_AGGREGATIONS = Namespace.DSL.fieldName(HAS_AGGREGATIONS);
    public static final String QUERY_FIELD_SEARCH_HITS = Namespace.DSL.fieldName(SEARCH_HITS);
    public static final String QUERY_FIELD_SEARCH_HITS_GTE = Namespace.DSL.fieldName(SEARCH_HITS_GTE);
    public static final String QUERY_FIELD_IS_REMOTE = Namespace.DSL.fieldName(IS_REMOTE);

    // Where has_aggregations and is_remote were written before they moved under dsl. Still written: readers query them there.
    private static final RootField SHIPPED_HAS_AGGREGATIONS = Namespace.ROOT.field(HAS_AGGREGATIONS);
    private static final RootField SHIPPED_IS_REMOTE = Namespace.ROOT.field(IS_REMOTE);

    public SearchLogProducer() {
        super(Namespace.DSL);
    }

    @Override
    public Optional<QueryLogMessage> produce(
        SearchCaptureContext context,
        ActionLoggingFields additionalFields,
        ToXContent.Params formatParams
    ) {
        if (Arrays.equals(NEVER_MATCH, context.getIndexNames())) {
            // Exclude no-match pattern searches, there's not much use in them
            return Optional.empty();
        }
        QueryLogMessage msg = produceCommon(context, additionalFields);
        msg.field(QueryLogging.QUERY, context.getQuery(formatParams));
        msg.field(QueryLogging.INDICES, context.getIndices());
        msg.field(QueryLogging.RESULT_COUNT, context.getResultCount());
        if (context.hasAggregations()) {
            msg.field(HAS_AGGREGATIONS, SHIPPED_HAS_AGGREGATIONS, true);
        }
        var totalHits = context.getTotalHits();
        if (totalHits != null) {
            msg.field(SEARCH_HITS, totalHits.value());
            if (totalHits.relation() != TotalHits.Relation.EQUAL_TO) {
                msg.field(SEARCH_HITS_GTE, true);
            }
        }

        var searchLoad = context.getSearchLoad();
        if (searchLoad != null) {
            msg.searchLoad(searchLoad);
        }

        var clusters = context.getClusters();
        var remotes = context.getRemoteClusterAliases(clusters);
        if (remotes.isEmpty() == false) {
            msg.field(QueryLogging.REMOTES, remotes);
            msg.field(QueryLogging.REMOTE_COUNT, remotes.size());
            // Count statuses
            msg.field(QueryLogging.CLUSTERS.sub("total"), clusters.size());
            context.getCountsByStatus(clusters).forEach((status, count) -> msg.field(QueryLogging.CLUSTERS.sub(status), count));
        }
        if (context.isFromRemote()) {
            msg.field(IS_REMOTE, SHIPPED_IS_REMOTE, true);
        }
        return Optional.of(msg);
    }

}
