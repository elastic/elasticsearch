/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.codec.tsdb.pipeline;

import org.elasticsearch.core.Booleans;

/**
 * A {@link PipelineConfigResolver} that returns a per-field pipeline:
 *
 * <ul>
 *   <li>The {@code @timestamp} field and monotonic long counters
 *       ({@link MetricRole#COUNTER} with {@link PipelineDescriptor.DataType#LONG})
 *       use {@code splitDelta > delta > offset > gcd > bitPack} to recover compression on
 *       TSDB boundary blocks (where {@code _tsid} transitions cause
 *       {@link org.elasticsearch.index.codec.tsdb.pipeline.numeric.stages.DeltaCodecStage}
 *       to decline and bit-pack to use {@code log2(time_range)} bits per value).</li>
 *   <li>Double gauges ({@link PipelineDescriptor.DataType#DOUBLE} with
 *       {@link MetricRole#GAUGE}) use {@code alpDouble > delta > offset > gcd > bitPack}
 *       so ALP can convert the IEEE 754 doubles to integer mantissas before the standard
 *       integer transforms compress them further. {@code delta} is included even though
 *       gauges are typically non-monotonic: stages opt out per block, so it costs nothing
 *       on oscillating blocks and shaves bits on any block where the gauge does happen to
 *       run monotonically.</li>
 *   <li>Double counters ({@link PipelineDescriptor.DataType#DOUBLE} with
 *       {@link MetricRole#COUNTER}) use {@code alpDouble > splitDelta > delta > offset >
 *       gcd > bitPack}, mirroring the long-counter routing on top of ALP. The post-ALP
 *       mantissa stream preserves the original counter shape (ALP is order-preserving),
 *       so {@code splitDelta} sees the same {@code _tsid} boundary flips it would on raw
 *       longs and produces the same compaction. {@code kMax} is sized from
 *       {@code blockSize} as {@code clamp(blockSize / 32, 4, 64)} so large blocks with
 *       many resets do not bow out under the default cap.</li>
 *   <li>All other fields use the ES819 baseline {@code delta > offset > gcd > bitPack}.</li>
 * </ul>
 *
 * <p>The two production block sizes ({@code 128} and {@code 512}, see
 * {@code ES95TSDBDocValuesFormat.NUMERIC_BLOCK_SHIFT} and {@code NUMERIC_LARGE_BLOCK_SHIFT})
 * have their {@link PipelineConfig} precomputed at class load for the baseline, split-delta,
 * ALP-double-gauge, and ALP-double-counter variants, so the per-field write path reuses a
 * single instance instead of rebuilding the same builder chain on every call. Unknown
 * block sizes (e.g. those used by unit tests) fall back to a fresh build.
 *
 * <p><b>Experimental, for benchmarking only.</b> By default (opt out with the JVM option
 * {@code -Des.tsdb.numeric.byte_aligned_zstd.enabled=false}) the resolver keeps the same stage
 * routing but replaces the terminal {@code bitPack} with {@code byteAlignedZstd} and ignores the index
 * block size in favour of {@code es.tsdb.numeric.byte_aligned_zstd.block_size} (default
 * {@code 2048}, a power of two of at least {@code 128}), so zstd sees enough values per block
 * to find matches. {@code es.tsdb.numeric.byte_aligned_zstd.level} sets the zstd level
 * (default {@code 19}). Segments written either way stay readable either way, because the
 * decoder is rebuilt from the persisted {@link PipelineDescriptor}.
 */
public final class StaticPipelineConfigResolver implements PipelineConfigResolver {

    /** Shared stateless instance; mirrors the {@code INSTANCE} pattern used by stage classes. */
    public static final StaticPipelineConfigResolver INSTANCE = new StaticPipelineConfigResolver();

    // NOTE: matches the literal field name used in IndexSortConfig for the TSDB primary
    // sort. Kept local to avoid pulling cluster.metadata into the codec package.
    private static final String TIMESTAMP_FIELD_NAME = "@timestamp";

    static final String BYTE_ALIGNED_ZSTD_ENABLED_PROPERTY = "es.tsdb.numeric.byte_aligned_zstd.enabled";
    static final String BYTE_ALIGNED_ZSTD_BLOCK_SIZE_PROPERTY = "es.tsdb.numeric.byte_aligned_zstd.block_size";
    static final String BYTE_ALIGNED_ZSTD_LEVEL_PROPERTY = "es.tsdb.numeric.byte_aligned_zstd.level";

    private static final boolean BYTE_ALIGNED_ZSTD_ENABLED = Booleans.parseBoolean(
        System.getProperty(BYTE_ALIGNED_ZSTD_ENABLED_PROPERTY, "true")
    );
    private static final int BYTE_ALIGNED_ZSTD_BLOCK_SIZE = parseBlockSize(
        System.getProperty(BYTE_ALIGNED_ZSTD_BLOCK_SIZE_PROPERTY, "2048")
    );
    private static final int BYTE_ALIGNED_ZSTD_LEVEL = Integer.parseInt(
        System.getProperty(BYTE_ALIGNED_ZSTD_LEVEL_PROPERTY, Integer.toString(StageSpec.ByteAlignedZstdPayload.DEFAULT_LEVEL))
    );

    private static final PipelineConfig BLOCK_128 = build(128);
    private static final PipelineConfig BLOCK_512 = build(512);
    private static final PipelineConfig SPLIT_DELTA_BLOCK_128 = buildSplitDelta(128);
    private static final PipelineConfig SPLIT_DELTA_BLOCK_512 = buildSplitDelta(512);
    private static final PipelineConfig ALP_DOUBLE_GAUGE_BLOCK_128 = buildAlpDoubleGauge(128);
    private static final PipelineConfig ALP_DOUBLE_GAUGE_BLOCK_512 = buildAlpDoubleGauge(512);
    private static final PipelineConfig ALP_DOUBLE_COUNTER_BLOCK_128 = buildAlpDoubleCounter(128);
    private static final PipelineConfig ALP_DOUBLE_COUNTER_BLOCK_512 = buildAlpDoubleCounter(512);

    private static final PipelineConfig ZSTD_BASELINE = buildByteAlignedZstd(BYTE_ALIGNED_ZSTD_BLOCK_SIZE, BYTE_ALIGNED_ZSTD_LEVEL);
    private static final PipelineConfig ZSTD_SPLIT_DELTA = buildByteAlignedZstdSplitDelta(
        BYTE_ALIGNED_ZSTD_BLOCK_SIZE,
        BYTE_ALIGNED_ZSTD_LEVEL
    );
    private static final PipelineConfig ZSTD_ALP_DOUBLE_GAUGE = buildByteAlignedZstdAlpDoubleGauge(
        BYTE_ALIGNED_ZSTD_BLOCK_SIZE,
        BYTE_ALIGNED_ZSTD_LEVEL
    );
    private static final PipelineConfig ZSTD_ALP_DOUBLE_COUNTER = buildByteAlignedZstdAlpDoubleCounter(
        BYTE_ALIGNED_ZSTD_BLOCK_SIZE,
        BYTE_ALIGNED_ZSTD_LEVEL
    );

    private StaticPipelineConfigResolver() {}

    @Override
    public PipelineConfig resolve(final FieldContext context) {
        return BYTE_ALIGNED_ZSTD_ENABLED ? resolveByteAlignedZstd(context) : resolveBitPack(context);
    }

    /**
     * The production routing with the {@code bitPack} payload at the context's block size,
     * regardless of the experimental zstd switch. Public so tests outside this package can
     * check the routing while the switch is on by default.
     */
    public static PipelineConfig resolveBitPack(final FieldContext context) {
        if (useSplitDelta(context)) {
            return splitDeltaConfig(context.blockSize());
        }
        if (useAlpDoubleCounter(context)) {
            return alpDoubleCounterConfig(context.blockSize());
        }
        if (useAlpDoubleGauge(context)) {
            return alpDoubleGaugeConfig(context.blockSize());
        }
        return baselineConfig(context.blockSize());
    }

    /**
     * Same routing as {@link #resolveBitPack} with the experimental zstd payload and block size.
     * Package-private so tests can exercise it without setting the JVM system property.
     */
    static PipelineConfig resolveByteAlignedZstd(final FieldContext context) {
        if (useSplitDelta(context)) {
            return ZSTD_SPLIT_DELTA;
        }
        if (useAlpDoubleCounter(context)) {
            return ZSTD_ALP_DOUBLE_COUNTER;
        }
        if (useAlpDoubleGauge(context)) {
            return ZSTD_ALP_DOUBLE_GAUGE;
        }
        return ZSTD_BASELINE;
    }

    private static boolean useSplitDelta(final FieldContext context) {
        if (TIMESTAMP_FIELD_NAME.equals(context.fieldName())) {
            return true;
        }
        return context.dataType() == PipelineDescriptor.DataType.LONG && context.metricRole() == MetricRole.COUNTER;
    }

    private static boolean useAlpDoubleGauge(final FieldContext context) {
        return context.dataType() == PipelineDescriptor.DataType.DOUBLE && context.metricRole() == MetricRole.GAUGE;
    }

    private static boolean useAlpDoubleCounter(final FieldContext context) {
        return context.dataType() == PipelineDescriptor.DataType.DOUBLE && context.metricRole() == MetricRole.COUNTER;
    }

    private static PipelineConfig splitDeltaConfig(final int blockSize) {
        if (blockSize == 128) {
            return SPLIT_DELTA_BLOCK_128;
        }
        if (blockSize == 512) {
            return SPLIT_DELTA_BLOCK_512;
        }
        return buildSplitDelta(blockSize);
    }

    private static PipelineConfig alpDoubleGaugeConfig(final int blockSize) {
        if (blockSize == 128) {
            return ALP_DOUBLE_GAUGE_BLOCK_128;
        }
        if (blockSize == 512) {
            return ALP_DOUBLE_GAUGE_BLOCK_512;
        }
        return buildAlpDoubleGauge(blockSize);
    }

    private static PipelineConfig alpDoubleCounterConfig(final int blockSize) {
        if (blockSize == 128) {
            return ALP_DOUBLE_COUNTER_BLOCK_128;
        }
        if (blockSize == 512) {
            return ALP_DOUBLE_COUNTER_BLOCK_512;
        }
        return buildAlpDoubleCounter(blockSize);
    }

    private static PipelineConfig baselineConfig(final int blockSize) {
        if (blockSize == 128) {
            return BLOCK_128;
        }
        if (blockSize == 512) {
            return BLOCK_512;
        }
        return build(blockSize);
    }

    private static PipelineConfig build(final int blockSize) {
        return PipelineConfig.forLongs(blockSize).delta().offset().gcd().bitPack();
    }

    private static PipelineConfig buildSplitDelta(final int blockSize) {
        return PipelineConfig.forLongs(blockSize).splitDelta().delta().offset().gcd().bitPack();
    }

    private static PipelineConfig buildAlpDoubleGauge(final int blockSize) {
        return PipelineConfig.forDoubles(blockSize).alpDoubleStage().delta().offset().gcd().bitPack();
    }

    private static PipelineConfig buildAlpDoubleCounter(final int blockSize) {
        return PipelineConfig.forDoubles(blockSize).alpDoubleStage().splitDelta(splitDeltaKMax(blockSize)).delta().offset().gcd().bitPack();
    }

    static PipelineConfig buildByteAlignedZstd(final int blockSize, final int level) {
        return PipelineConfig.forLongs(blockSize).delta().offset().gcd().byteAlignedZstd(level);
    }

    static PipelineConfig buildByteAlignedZstdSplitDelta(final int blockSize, final int level) {
        return PipelineConfig.forLongs(blockSize).splitDelta().delta().offset().gcd().byteAlignedZstd(level);
    }

    static PipelineConfig buildByteAlignedZstdAlpDoubleGauge(final int blockSize, final int level) {
        return PipelineConfig.forDoubles(blockSize).alpDoubleStage().delta().offset().gcd().byteAlignedZstd(level);
    }

    static PipelineConfig buildByteAlignedZstdAlpDoubleCounter(final int blockSize, final int level) {
        return PipelineConfig.forDoubles(blockSize)
            .alpDoubleStage()
            .splitDelta(splitDeltaKMax(blockSize))
            .delta()
            .offset()
            .gcd()
            .byteAlignedZstd(level);
    }

    private static int parseBlockSize(final String value) {
        final int blockSize = Integer.parseInt(value);
        if (blockSize < 128 || (blockSize & (blockSize - 1)) != 0) {
            throw new IllegalArgumentException(
                "[" + BYTE_ALIGNED_ZSTD_BLOCK_SIZE_PROPERTY + "] must be a power of two of at least 128, got [" + value + "]"
            );
        }
        return blockSize;
    }

    private static int splitDeltaKMax(final int blockSize) {
        return Math.clamp((long) blockSize / 32, 4, StageSpec.SplitDeltaStage.MAX_K_MAX);
    }
}
