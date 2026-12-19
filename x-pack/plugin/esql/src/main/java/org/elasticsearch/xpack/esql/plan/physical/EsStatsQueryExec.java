/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.tree.NodeUtils;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.util.Queries;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

import static java.util.Arrays.asList;
import static org.elasticsearch.index.query.QueryBuilders.boolQuery;

/**
 * Specialized query class for retrieving statistics about the underlying data and not the actual documents.
 * For that see {@link EsQueryExec}
 */
public class EsStatsQueryExec extends LeafExec implements EstimatesRowSize, DataSourceExec {

    public enum StatsType {
        COUNT,
    }

    public sealed interface Stat {
        List<ElementType> tagTypes();
    }

    public record BasicStat(String name, StatsType type, QueryBuilder query) implements Stat {
        public QueryBuilder filter(QueryBuilder sourceQuery) {
            if (query == null) {
                return sourceQuery;
            }
            QueryBuilder combined = Queries.combine(Queries.Clause.FILTER, asList(sourceQuery, query));
            // The source query comes back as is when it already requires this one. It belongs to the plan, so boost a copy.
            return (combined == sourceQuery ? boolQuery().filter(sourceQuery) : combined).boost(0.0f);
        }

        @Override
        public List<ElementType> tagTypes() {
            return List.of();
        }
    }

    public record ByStat(List<EsQueryExec.QueryBuilderAndTags> queryBuilderAndTags) implements Stat {
        public ByStat {
            if (queryBuilderAndTags.isEmpty()) {
                throw new IllegalStateException("ByStat must have at least one queryBuilderAndTags");
            }
        }

        @Override
        public List<ElementType> tagTypes() {
            return List.of(switch (queryBuilderAndTags.getFirst().tags().getFirst()) {
                case Integer i -> ElementType.INT;
                case Long l -> ElementType.LONG;
                case BytesRef b -> ElementType.BYTES_REF;
                default -> throw new IllegalStateException(
                    "Unsupported tag type in ByStat: " + queryBuilderAndTags.getFirst().tags().getFirst()
                );
            });
        }

        @Override
        public String toString() {
            final StringBuffer sb = new StringBuffer("ByStat{");
            sb.append("queryBuilderAndTags=").append(queryBuilderAndTags);
            sb.append('}');
            return sb.toString();
        }
    }

    private final String indexPattern;
    private final QueryBuilder query;
    private final Expression limit;
    private final List<Attribute> attrs;
    private final Stat stat;

    /**
     * The part of a {@code WHERE} that Lucene cannot run, which the count source evaluates on the docs the query matches. {@code null} when
     * the count is of the query alone.
     */
    @Nullable
    private final Expression residualFilter;

    public EsStatsQueryExec(
        Source source,
        String indexPattern,
        @Nullable QueryBuilder query,
        Expression limit,
        List<Attribute> attributes,
        Stat stat
    ) {
        this(source, indexPattern, query, limit, attributes, stat, null);
    }

    public EsStatsQueryExec(
        Source source,
        String indexPattern,
        @Nullable QueryBuilder query,
        Expression limit,
        List<Attribute> attributes,
        Stat stat,
        @Nullable Expression residualFilter
    ) {
        super(source);
        this.indexPattern = indexPattern;
        this.query = query;
        this.limit = limit;
        this.attrs = attributes;
        this.stat = stat;
        this.residualFilter = residualFilter;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("not serialized");
    }

    @Override
    protected NodeInfo<EsStatsQueryExec> info() {
        return NodeInfo.create(this, EsStatsQueryExec::new, indexPattern, query, limit, attrs, stat, residualFilter);
    }

    public @Nullable QueryBuilder query() {
        return query;
    }

    public Stat stat() {
        return stat;
    }

    @Nullable
    public Expression residualFilter() {
        return residualFilter;
    }

    @Override
    public List<Attribute> output() {
        return attrs;
    }

    public Expression limit() {
        return limit;
    }

    @Override
    // TODO - get the estimation outside the plan so it doesn't touch the plan
    public PhysicalPlan estimateRowSize(State state) {
        int size;
        state.add(false, attrs);
        size = state.consumeAllFields(false);
        return this;
    }

    @Override
    public int hashCode() {
        return Objects.hash(indexPattern, query, limit, attrs, stat, residualFilter);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }

        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }

        EsStatsQueryExec other = (EsStatsQueryExec) obj;
        return Objects.equals(indexPattern, other.indexPattern)
            && Objects.equals(attrs, other.attrs)
            && Objects.equals(query, other.query)
            && Objects.equals(limit, other.limit)
            && Objects.equals(stat, other.stat)
            && Objects.equals(residualFilter, other.residualFilter);
    }

    @Override
    public void nodeString(StringBuilder sb, NodeStringFormat format, NodeStringMapper mapper) {
        sb.append(nodeName()).append('[').append(mapper.index(indexPattern)).append("], stats[");
        // The stats descriptor + raw query DSL both carry user content (field references inside
        // aggregations, predicate values inside the Lucene query) that we can't safely walk into;
        // route them through the opaque mapper — raw under identity, redacted under anonymization.
        sb.append(mapper.opaque(String.valueOf(stat)))
            .append("], query[")
            .append(mapper.opaque(query != null ? Strings.toString(query, false, true) : ""))
            .append(']');
        NodeUtils.toString(sb, attrs, format, mapper);
        sb.append(", limit[").append(limit != null ? limit.toString(format) : "").append("], ");
        if (residualFilter != null) {
            sb.append(" residualFilter[");
            NodeUtils.toString(sb, residualFilter, format, mapper);
            sb.append(']');
        }
    }
}
