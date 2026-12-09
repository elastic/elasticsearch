/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.querydsl.query;

import org.apache.lucene.search.Query;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.index.query.LeafQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.Objects;

/**
 * A query builder of {@link TsidSampleQuery}, which samples whole time series.
 */
public class TsidSampleQueryBuilder extends LeafQueryBuilder<TsidSampleQueryBuilder> {
    private static final TransportVersion ESQL_TSID_SAMPLE_QUERY = TransportVersion.fromName("esql_tsid_sample_query");

    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        QueryBuilder.class,
        "esql_tsid_sample",
        TsidSampleQueryBuilder::new
    );

    private final double probability;
    private final long seed;

    public TsidSampleQueryBuilder(double probability, long seed) {
        this.probability = probability;
        this.seed = seed;
    }

    TsidSampleQueryBuilder(StreamInput in) throws IOException {
        super(in);
        this.probability = in.readDouble();
        this.seed = in.readLong();
    }

    @Override
    protected void doWriteTo(StreamOutput out) throws IOException {
        out.writeDouble(probability);
        out.writeLong(seed);
    }

    public double probability() {
        return probability;
    }

    public long seed() {
        return seed;
    }

    @Override
    protected Query doToQuery(SearchExecutionContext context) {
        return new TsidSampleQuery(probability, seed);
    }

    @Override
    protected void doXContent(XContentBuilder builder, Params params) throws IOException {
        builder.startObject(ENTRY.name);
        builder.field("probability", probability);
        builder.field("seed", seed);
        printBoostAndQueryName(builder);
        builder.endObject();
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    public TransportVersion getMinimalSupportedVersion() {
        return ESQL_TSID_SAMPLE_QUERY;
    }

    @Override
    protected boolean doEquals(TsidSampleQueryBuilder other) {
        return probability == other.probability && seed == other.seed;
    }

    @Override
    protected int doHashCode() {
        return Objects.hash(probability, seed);
    }
}
