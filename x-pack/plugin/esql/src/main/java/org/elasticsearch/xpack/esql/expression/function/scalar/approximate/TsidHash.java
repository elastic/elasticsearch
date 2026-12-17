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
import org.elasticsearch.compute.ann.Fixed;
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
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushTsidSampleToSource;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.compute.ann.Fixed.Scope.THREAD_LOCAL;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.FIRST;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.SECOND;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isType;

/**
 * Hashes a time series ID and a seed to a number that is uniformly distributed between 0 (inclusive) and 1 (exclusive).
 * It's meant for {@link ApproximationPlan}, to sample whole time series: a time series is in a sample drawn with probability
 * {@code p} when {@code TSID_HASH(_tsid, seed) < p}. So it is either in the sample with all its documents, or not at all,
 * and with the same seed, a larger sample contains every smaller one. Different seeds give independent samples, so each
 * query picks a random seed.
 * <p>
 * On the {@code _tsid} of an index, {@code TSID_HASH(_tsid, seed) < p} is pushed down to Lucene by
 * {@link PushTsidSampleToSource}, which skips the documents of time series that aren't sampled.
 * <p>
 * This function is used internally by approximation, and is not exposed to users via the
 * {@link EsqlFunctionRegistry}.
 */
public class TsidHash extends EsqlScalarFunction implements AnyNullIsNull {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(Expression.class, "TsidHash", TsidHash::new);

    private final Expression tsid;
    private final Expression seed;

    @FunctionInfo(
        appliesTo = { @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.GA) },
        returnType = { "double" },
        signatures = { @Signature(params = { "tsid", "long" }, returnType = "double") },
        briefSummary = "Hashes a time series ID to a number between 0 (inclusive) and 1 (exclusive).",
        description = "Hashes a time series ID and a seed to a number that is uniformly distributed between 0 (inclusive) "
            + "and 1 (exclusive).",
        type = FunctionType.SCALAR
    )
    public TsidHash(
        Source source,
        @Param(name = "tsid", type = { "tsid" }, description = "The time series ID.") Expression tsid,
        @Param(name = "seed", type = { "long" }, description = "Different seeds give independent hashes.") Expression seed
    ) {
        super(source, Arrays.asList(tsid, seed));
        this.tsid = tsid;
        this.seed = seed;
    }

    private TsidHash(StreamInput in) throws IOException {
        this(Source.readFrom((PlanStreamInput) in), in.readNamedWriteable(Expression.class), in.readNamedWriteable(Expression.class));
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        source().writeTo(out);
        out.writeNamedWriteable(tsid);
        out.writeNamedWriteable(seed);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    /**
     * Hashes a time series ID to a number that is uniformly distributed between 0 (inclusive) and 1 (exclusive).
     * Different seeds give independent numbers for the same time series.
     * <p>
     * The whole {@code _tsid} is hashed, because it identifies a time series in a time-series query: the
     * time-series aggregate groups by the {@code _tsid} bytes. So a time series gets the same number in every
     * shard and index where it has the same {@code _tsid}. When indices use different {@code _tsid} layouts, the
     * same dimensions give different {@code _tsid}s, which the query treats as different time series, and which
     * get independent numbers. Only parts of the {@code _tsid} aren't enough, because in some layouts (e.g.
     * the raw layout of old indices), different time series can share them.
     */
    @Evaluator
    public static double process(
        BytesRef tsid,
        long seed,
        @Fixed(includeInToString = false, scope = THREAD_LOCAL) MurmurHash3.Hash128 scratch
    ) {
        MurmurHash3.Hash128 hash = MurmurHash3.hash128(tsid.bytes, tsid.offset, tsid.length, seed, scratch);
        // Take the top 53 bits as a double between 0 (inclusive) and 1 (exclusive).
        return (hash.h1 >>> 11) * 0x1.0p-53;
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        return new TsidHashEvaluator.Factory(
            source(),
            toEvaluator.apply(tsid),
            toEvaluator.apply(seed),
            context -> new MurmurHash3.Hash128()
        );
    }

    @Override
    public DataType dataType() {
        return DataType.DOUBLE;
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
        return isType(seed, t -> t == DataType.LONG, sourceText(), SECOND, "long");
    }

    @Override
    public boolean foldable() {
        return tsid.foldable() && seed.foldable();
    }

    @Override
    public Expression replaceChildren(List<Expression> newChildren) {
        return new TsidHash(source(), newChildren.get(0), newChildren.get(1));
    }

    @Override
    protected NodeInfo<? extends Expression> info() {
        return NodeInfo.create(this, TsidHash::new, tsid, seed);
    }

    public Expression tsid() {
        return tsid;
    }

    public Expression seed() {
        return seed;
    }
}
