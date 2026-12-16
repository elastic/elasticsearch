/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.expression.predicate;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.lucene.query.TsidPrefixRange;
import org.elasticsearch.xpack.esql.capabilities.TranslationAware;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.LeafExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.querydsl.query.Query;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.planner.TranslatorHandler;
import org.elasticsearch.xpack.esql.querydsl.query.TranslationAwareExpressionQuery;
import org.elasticsearch.xpack.esql.querydsl.query.TsidPrefixRangeQueryBuilder;

import java.io.IOException;
import java.util.Objects;

/**
 * Matches the docs whose {@code _tsid} falls in a prefix range. This predicate must be pushed down to Lucene.
 */
public final class TsidPrefixInRange extends LeafExpression implements TranslationAware {
    public static final TransportVersion ESQL_TSID_PREFIX_IN_RANGE = TransportVersion.fromName("esql_tsid_prefix_in_range");
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "TsidPrefixInRange",
        TsidPrefixInRange::new
    );

    private final TsidPrefixRange range;

    public TsidPrefixInRange(Source source, TsidPrefixRange range) {
        super(source);
        this.range = range;
    }

    private TsidPrefixInRange(StreamInput in) throws IOException {
        this(Source.readFrom((PlanStreamInput) in), new TsidPrefixRange(in));
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        source().writeTo(out);
        range.writeTo(out);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    public TsidPrefixRange range() {
        return range;
    }

    @Override
    public Nullability nullable() {
        return Nullability.FALSE;
    }

    @Override
    public DataType dataType() {
        return DataType.BOOLEAN;
    }

    @Override
    public Translatable translatable(LucenePushdownPredicates pushdownPredicates) {
        return Translatable.YES;
    }

    @Override
    public Query asQuery(LucenePushdownPredicates pushdownPredicates, TranslatorHandler handler) {
        return new TranslationAwareExpressionQuery(source(), new TsidPrefixRangeQueryBuilder(range));
    }

    @Override
    protected NodeInfo<TsidPrefixInRange> info() {
        return NodeInfo.create(this, TsidPrefixInRange::new, range);
    }

    @Override
    public int hashCode() {
        return Objects.hash(range);
    }

    @Override
    public boolean equals(Object obj) {
        return obj instanceof TsidPrefixInRange other && range.equals(other.range);
    }
}
