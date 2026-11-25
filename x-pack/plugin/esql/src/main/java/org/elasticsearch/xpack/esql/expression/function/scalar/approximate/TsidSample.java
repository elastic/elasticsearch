/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.approximate;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.hash.MurmurHash3;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.ann.Evaluator;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.xpack.esql.approximation.ApproximationPlan;
import org.elasticsearch.xpack.esql.core.expression.AnyNullIsNull;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.EsqlFunctionRegistry;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesTo;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesToLifecycle;
import org.elasticsearch.xpack.esql.expression.function.FunctionInfo;
import org.elasticsearch.xpack.esql.expression.function.FunctionType;
import org.elasticsearch.xpack.esql.expression.function.Param;
import org.elasticsearch.xpack.esql.expression.function.Signature;
import org.elasticsearch.xpack.esql.expression.function.scalar.EsqlScalarFunction;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.FIRST;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.SECOND;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.THIRD;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isType;

/**
 * Whether a time series is in a sample of whole time series, that is drawn with the given probability.
 * It is used by {@link ApproximationPlan} to sample time series. A time series is in the sample when a
 * hash of its {@code _tsid} and a seed (see {@link #hash}) is less than the probability, so a time series
 * is either in the sample with all its documents, or not at all, and with the same seed, a larger sample
 * contains every smaller one. Each query picks a random seed, so that queries draw independent samples.
 * <p>
 * This function is used internally by approximation, and is not exposed to users via the
 * {@link EsqlFunctionRegistry}.
 */
public class TsidSample extends EsqlScalarFunction implements AnyNullIsNull {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "TsidSample",
        TsidSample::new
    );

    private final Expression tsid;
    private final Expression probability;
    private final Expression seed;

    @FunctionInfo(
        appliesTo = { @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.GA) },
        returnType = { "boolean" },
        signatures = { @Signature(params = { "tsid", "double", "long" }, returnType = "boolean") },
        briefSummary = "Whether a time series is in a sample of time series with the given probability.",
        description = "Whether a time series is in a sample of whole time series, that is drawn with the given probability.",
        type = FunctionType.SCALAR
    )
    public TsidSample(
        Source source,
        @Param(name = "tsid", type = { "tsid" }, description = "The time series ID.") Expression tsid,
        @Param(name = "probability", type = { "double" }, description = "The probability to sample a time series.") Expression probability,
        @Param(name = "seed", type = { "long" }, description = "Different seeds give independent samples.") Expression seed
    ) {
        super(source, Arrays.asList(tsid, probability, seed));
        this.tsid = tsid;
        this.probability = probability;
        this.seed = seed;
    }

    private TsidSample(StreamInput in) throws IOException {
        this(
            Source.readFrom((PlanStreamInput) in),
            in.readNamedWriteable(Expression.class),
            in.readNamedWriteable(Expression.class),
            in.readNamedWriteable(Expression.class)
        );
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        source().writeTo(out);
        out.writeNamedWriteable(tsid);
        out.writeNamedWriteable(probability);
        out.writeNamedWriteable(seed);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Evaluator
    public static boolean process(BytesRef tsid, double probability, long seed) {
        return hash(tsid, seed) < probability;
    }

    /**
     * Hashes a time series ID to a number that is uniformly distributed between 0 (inclusive) and 1 (exclusive).
     * Different seeds give independent numbers for the same time series.
     * <p>
     * The whole {@code _tsid} is hashed, because it identifies a time series in a time-series query: the
     * time-series aggregate groups by the {@code _tsid} bytes. So a time series gets the same number in every
     * shard and index where it has the same {@code _tsid}. When indices use different {@code _tsid} layouts, the
     * same dimensions give different {@code _tsid}s, which the query treats as different time series, and which
     * are sampled independently. Only parts of the {@code _tsid} aren't enough, because in some layouts (e.g.
     * the raw layout of old indices), different time series can share them.
     */
    static double hash(BytesRef tsid, long seed) {
        MurmurHash3.Hash128 hash = MurmurHash3.hash128(tsid.bytes, tsid.offset, tsid.length, seed, new MurmurHash3.Hash128());
        // Take the top 53 bits as a double between 0 (inclusive) and 1 (exclusive).
        return (hash.h1 >>> 11) * 0x1.0p-53;
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        return new TsidSampleEvaluator.Factory(source(), toEvaluator.apply(tsid), toEvaluator.apply(probability), toEvaluator.apply(seed));
    }

    @Override
    public DataType dataType() {
        return DataType.BOOLEAN;
    }

    @Override
    protected TypeResolution resolveType() {
        if (childrenResolved() == false) {
            return new TypeResolution("Unresolved children");
        }
        TypeResolution resolution = isType(tsid, t -> t == DataType.TSID_DATA_TYPE, sourceText(), FIRST, "tsid");
        if (resolution.unresolved()) {
            return resolution;
        }
        resolution = isType(probability, t -> t == DataType.DOUBLE, sourceText(), SECOND, "double");
        if (resolution.unresolved()) {
            return resolution;
        }
        return isType(seed, t -> t == DataType.LONG, sourceText(), THIRD, "long");
    }

    @Override
    public boolean foldable() {
        return tsid.foldable() && probability.foldable() && seed.foldable();
    }

    @Override
    public Expression replaceChildren(List<Expression> newChildren) {
        return new TsidSample(source(), newChildren.get(0), newChildren.get(1), newChildren.get(2));
    }

    @Override
    protected NodeInfo<? extends Expression> info() {
        return NodeInfo.create(this, TsidSample::new, tsid, probability, seed);
    }

    public Expression tsid() {
        return tsid;
    }

    public Expression probability() {
        return probability;
    }

    public Expression seed() {
        return seed;
    }
}
