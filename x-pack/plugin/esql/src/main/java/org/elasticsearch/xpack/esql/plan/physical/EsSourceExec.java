/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.physical;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.tree.NodeUtils;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.plan.PrunableSource;
import org.elasticsearch.xpack.esql.plan.PruningConditions;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class EsSourceExec extends LeafExec implements DataSourceExec, PrunableSource {

    private static final TransportVersion REMOVE_NAME_WITH_MODS = TransportVersion.fromName("esql_es_source_remove_name_with_mods");

    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        PhysicalPlan.class,
        "EsSourceExec",
        EsSourceExec::readFrom
    );

    private final String indexPattern;
    private final IndexMode indexMode;
    private final List<Attribute> attributes;
    private final QueryBuilder query;
    private final PruningConditions pruningConditions;

    public EsSourceExec(EsRelation relation) {
        this(relation.source(), relation.indexPattern(), relation.indexMode(), relation.output(), null, relation.pruningConditionsHolder());
    }

    public EsSourceExec(Source source, String indexPattern, IndexMode indexMode, List<Attribute> attributes, QueryBuilder query) {
        this(source, indexPattern, indexMode, attributes, query, PruningConditions.EMPTY);
    }

    public EsSourceExec(
        Source source,
        String indexPattern,
        IndexMode indexMode,
        List<Attribute> attributes,
        QueryBuilder query,
        PruningConditions pruningConditions
    ) {
        super(source);
        this.indexPattern = indexPattern;
        this.indexMode = indexMode;
        this.attributes = attributes;
        this.query = query;
        this.pruningConditions = Objects.requireNonNull(pruningConditions);
    }

    private static EsSourceExec readFrom(StreamInput in) throws IOException {
        var source = Source.readFrom((PlanStreamInput) in);
        String indexPattern = in.readString();
        if (in.getTransportVersion().supports(REMOVE_NAME_WITH_MODS) == false) {
            in.readMap(IndexMode::readFrom);
        }
        var attributes = in.readNamedWriteableCollectionAsList(Attribute.class);
        var query = in.readOptionalNamedWriteable(QueryBuilder.class);
        var indexMode = IndexMode.fromString(in.readString());
        PruningConditions pruningConditions = in.getTransportVersion().supports(ESQL_SOURCE_PRUNING_CONDITIONS)
            ? PruningConditions.readFrom(in)
            : PruningConditions.EMPTY;
        return new EsSourceExec(source, indexPattern, indexMode, attributes, query, pruningConditions);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        Source.EMPTY.writeTo(out);
        out.writeString(indexPattern);
        if (out.getTransportVersion().supports(REMOVE_NAME_WITH_MODS) == false) {
            out.writeMap(Map.<String, IndexMode>of(), (o, v) -> IndexMode.writeTo(v, out));
        }
        out.writeNamedWriteableCollection(output());
        out.writeOptionalNamedWriteable(query());
        out.writeString(indexMode().getName());
        if (out.getTransportVersion().supports(ESQL_SOURCE_PRUNING_CONDITIONS)) {
            pruningConditions.writeTo(out);
        }
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    public String indexPattern() {
        return indexPattern;
    }

    public IndexMode indexMode() {
        return indexMode;
    }

    public QueryBuilder query() {
        return query;
    }

    @Override
    public PruningConditions pruningConditionsHolder() {
        return pruningConditions;
    }

    public EsSourceExec withQuery(QueryBuilder newQuery) {
        return new EsSourceExec(source(), indexPattern, indexMode, attributes, newQuery, pruningConditions);
    }

    @Override
    public EsSourceExec withPruningConditions(List<Expression> conditions) {
        PruningConditions next = pruningConditions.append(conditions);
        if (next == pruningConditions) {
            return this;
        }
        return new EsSourceExec(source(), indexPattern, indexMode, attributes, query, next);
    }

    @Override
    public List<Attribute> output() {
        return attributes;
    }

    @Override
    protected NodeInfo<? extends PhysicalPlan> info() {
        return NodeInfo.create(this, EsSourceExec::new, indexPattern, indexMode, attributes, query, pruningConditions);
    }

    @Override
    public int hashCode() {
        return Objects.hash(indexPattern, indexMode, attributes, query, pruningConditions);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }

        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }

        EsSourceExec other = (EsSourceExec) obj;
        return Objects.equals(indexPattern, other.indexPattern)
            && Objects.equals(indexMode, other.indexMode)
            && Objects.equals(attributes, other.attributes)
            && Objects.equals(query, other.query)
            && Objects.equals(pruningConditions, other.pruningConditions);
    }

    @Override
    public void nodeString(StringBuilder sb, NodeStringFormat format, NodeStringMapper mapper) {
        sb.append(nodeName()).append('[').append(mapper.index(indexPattern)).append(']');
        if (pruningConditions.isEmpty() == false) {
            sb.append("[pruning=").append(mapper.opaque(pruningConditions.toString())).append(']');
        }
        NodeUtils.toString(sb, attributes, format, mapper);
    }

}
