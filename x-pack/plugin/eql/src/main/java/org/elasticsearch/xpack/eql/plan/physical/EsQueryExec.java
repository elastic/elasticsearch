/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.eql.plan.physical;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.search.fetch.subphase.FetchSourceContext;
import org.elasticsearch.search.sort.SortBuilder;
import org.elasticsearch.search.sort.SortBuilders;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.xpack.eql.execution.payload.EventPayload;
import org.elasticsearch.xpack.eql.execution.search.BasicQueryClient;
import org.elasticsearch.xpack.eql.execution.search.PITAwareQueryClient;
import org.elasticsearch.xpack.eql.execution.search.QueryRequest;
import org.elasticsearch.xpack.eql.execution.search.SourceGenerator;
import org.elasticsearch.xpack.eql.querydsl.container.QueryContainer;
import org.elasticsearch.xpack.eql.session.EqlConfiguration;
import org.elasticsearch.xpack.eql.session.EqlSession;
import org.elasticsearch.xpack.eql.session.Payload;
import org.elasticsearch.xpack.ql.expression.Attribute;
import org.elasticsearch.xpack.ql.tree.NodeInfo;
import org.elasticsearch.xpack.ql.tree.Source;

import java.util.Collections;
import java.util.List;
import java.util.Objects;

public class EsQueryExec extends LeafExec {

    private final List<Attribute> output;
    private final QueryContainer queryContainer;

    public EsQueryExec(Source source, List<Attribute> output, QueryContainer queryContainer) {
        super(source);
        this.output = output;
        this.queryContainer = queryContainer;
    }

    @Override
    protected NodeInfo<EsQueryExec> info() {
        return NodeInfo.create(this, EsQueryExec::new, output, queryContainer);
    }

    public EsQueryExec with(QueryContainer queryContainer) {
        return new EsQueryExec(source(), output, queryContainer);
    }

    @Override
    public List<Attribute> output() {
        return output;
    }

    /*
     * {@param includeFetchFields} should be true for event queries and false for in progress sequence queries
     * Fetching fields during in progress sequence queries is unnecessary.
     */
    public SearchSourceBuilder source(EqlSession session, boolean includeFetchFields) {
        EqlConfiguration cfg = session.configuration();
        // by default use the configuration size
        return SourceGenerator.sourceBuilder(
            queryContainer,
            cfg.filter(),
            includeFetchFields ? cfg.fetchFields() : null,
            cfg.runtimeMappings()
        );
    }

    @Override
    public void execute(EqlSession session, ActionListener<Payload> listener) {
        boolean externalPit = session.configuration().externalPointInTime() != null;
        QueryRequest request;
        BasicQueryClient client;
        if (externalPit) {
            request = () -> source(session, false).sort(SortBuilders.pitTiebreaker());
            client = new PITAwareQueryClient(session);
        } else {
            // endpoint - fetch all source, unless the caller reads none
            request = () -> source(session, true).fetchSource(FetchSourceContext.of(session.configuration().fetchSource()));
            client = new BasicQueryClient(session);
        }
        boolean reverse = shouldReverse(request);
        client.query(request, listener.safeMap(r -> {
            var res = new EventPayload(r, client.searchFailures(r), externalPit);
            if (reverse) {
                Collections.reverse(res.values());
            }
            if (session.configuration().keepFetchCharge()) {
                res.adoptFetchCharge(r.transferCoordinatorFetchCharge());
            }
            return res;
        }));
    }

    private static boolean shouldReverse(QueryRequest query) {
        SearchSourceBuilder searchSource = query.searchSource();
        // since all results need to be ASC, use this hack to figure out whether the results need to be flipped
        for (SortBuilder<?> sort : searchSource.sorts()) {
            if (sort.order() == SortOrder.DESC) {
                return true;
            }
        }
        return false;
    }

    @Override
    public int hashCode() {
        return Objects.hash(queryContainer, output);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }

        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }

        EsQueryExec other = (EsQueryExec) obj;
        return Objects.equals(queryContainer, other.queryContainer) && Objects.equals(output, other.output);
    }

    @Override
    public String nodeString() {
        return nodeName() + "[" + queryContainer + "]";
    }

    public QueryContainer queryContainer() {
        return queryContainer;
    }
}
