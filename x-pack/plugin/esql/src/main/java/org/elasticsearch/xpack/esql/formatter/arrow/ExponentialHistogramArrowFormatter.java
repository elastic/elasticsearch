/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.formatter.arrow;

import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.vector.ipc.message.ArrowFieldNode;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.DoubleBlock;
import org.elasticsearch.compute.data.DoubleVector;
import org.elasticsearch.compute.data.ExponentialHistogramBlock;
import org.elasticsearch.compute.data.ExponentialHistogramScratch;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.LongVector;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.exponentialhistogram.BucketIterator;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.util.List;

/**
 * Conversion of {@link ExponentialHistogramBlock} to an Arrow struct matching the {@code exponential_histogram} field
 * structure: {@code Struct(scale: int32, sum: float64, min: float64, max: float64, zero: Struct(count: int64,
 * threshold: float64), positive: Struct(indices: List<int64>, counts: List<int64>), negative: Struct(indices:
 * List<int64>, counts: List<int64>))}.
 * <p>
 * The struct is null for a missing histogram. An empty histogram is a valid struct with empty bucket lists and null
 * {@code sum}, {@code min}, and {@code max} (following the Arrow convention that missing values are null rather than
 * NaN). The {@code scale}, {@code zero}, {@code positive}, and {@code negative} children and their nested fields and
 * lists are non-nullable. Total sample count is omitted as it is {@code zero.count + sum(positive.counts) +
 * sum(negative.counts)}. Multivalued columns are encoded as a list of structs.
 */
class ExponentialHistogramArrowFormatter extends BlockArrowFormatter {
    private final ScalarArrowFormatters.AsFloat64 doubleFormatter;

    ExponentialHistogramArrowFormatter(ArrowResponseState state, DataType esqlType) {
        super(state, esqlType, Types.MinorType.STRUCT);
        this.doubleFormatter = new ScalarArrowFormatters.AsFloat64(state, DataType.DOUBLE);
    }

    @Override
    public Field arrowField(String name) {
        var intType = new FieldType(false, Types.MinorType.INT.getType(), null);
        var longType = new FieldType(false, Types.MinorType.BIGINT.getType(), null);
        var doubleType = new FieldType(false, Types.MinorType.FLOAT8.getType(), null);
        var nullableDouble = FieldType.nullable(Types.MinorType.FLOAT8.getType());
        var zero = new Field(
            "zero",
            new FieldType(false, Types.MinorType.STRUCT.getType(), null),
            List.of(new Field("count", longType, null), new Field("threshold", doubleType, null))
        );
        var buckets = List.of(
            nonNullableListField("indices", Types.MinorType.BIGINT),
            nonNullableListField("counts", Types.MinorType.BIGINT)
        );
        var structType = new FieldType(false, Types.MinorType.STRUCT.getType(), null);
        return new Field(
            name,
            super.arrowField(name).getFieldType(),
            List.of(
                new Field("scale", intType, null),
                new Field("sum", nullableDouble, null),
                new Field("min", nullableDouble, null),
                new Field("max", nullableDouble, null),
                zero,
                new Field("positive", structType, buckets),
                new Field("negative", structType, buckets)
            )
        );
    }

    @Override
    public void convert(
        Block b,
        boolean asList,
        List<ArrowFieldNode> nodes,
        List<ArrowBuf> bufs,
        List<BufWriter> bufWriters,
        List<Releasable> releasables
    ) {
        ExponentialHistogramBlock block = (ExponentialHistogramBlock) b;
        int items = arrowValueCount(block, asList);

        // What the histograms hold is needed by several buffers, and reading it decodes the histograms. It is kept in vectors
        // instead of arrays so that the circuit breaker accounts for the memory it uses, which grows with the number of rows.
        IntVector scales;
        LongVector zeroCounts;
        DoubleVector zeroThresholds;
        IntVector positiveOffsets;
        IntVector negativeOffsets;
        LongVector positiveIndices;
        LongVector positiveCounts;
        LongVector negativeIndices;
        LongVector negativeCounts;
        try (
            IntVector.Builder scalesBuilder = block.blockFactory().newIntVectorBuilder(items);
            LongVector.Builder zeroCountsBuilder = block.blockFactory().newLongVectorBuilder(items);
            DoubleVector.Builder zeroThresholdsBuilder = block.blockFactory().newDoubleVectorBuilder(items);
            IntVector.Builder positiveOffsetsBuilder = block.blockFactory().newIntVectorBuilder(items + 1);
            IntVector.Builder negativeOffsetsBuilder = block.blockFactory().newIntVectorBuilder(items + 1);
            LongVector.Builder positiveIndicesBuilder = block.blockFactory().newLongVectorBuilder(items);
            LongVector.Builder positiveCountsBuilder = block.blockFactory().newLongVectorBuilder(items);
            LongVector.Builder negativeIndicesBuilder = block.blockFactory().newLongVectorBuilder(items);
            LongVector.Builder negativeCountsBuilder = block.blockFactory().newLongVectorBuilder(items)
        ) {
            ExponentialHistogramScratch scratch = new ExponentialHistogramScratch();
            int positiveTotal = 0;
            int negativeTotal = 0;
            positiveOffsetsBuilder.appendInt(0);
            negativeOffsetsBuilder.appendInt(0);
            Items cursor = new Items(block, asList);
            while (cursor.next()) {
                int index = cursor.valueIndex();
                if (index >= 0) {
                    var histogram = block.getExponentialHistogram(index, scratch);
                    scalesBuilder.appendInt(histogram.scale());
                    var zero = histogram.zeroBucket();
                    zeroCountsBuilder.appendLong(zero.count());
                    double threshold = zero.zeroThreshold();
                    zeroThresholdsBuilder.appendDouble(Double.isNaN(threshold) ? 0 : threshold);
                    positiveTotal = appendBuckets(
                        histogram.positiveBuckets().iterator(),
                        positiveIndicesBuilder,
                        positiveCountsBuilder,
                        positiveTotal
                    );
                    negativeTotal = appendBuckets(
                        histogram.negativeBuckets().iterator(),
                        negativeIndicesBuilder,
                        negativeCountsBuilder,
                        negativeTotal
                    );
                } else {
                    scalesBuilder.appendInt(0);
                    zeroCountsBuilder.appendLong(0);
                    zeroThresholdsBuilder.appendDouble(0);
                }
                positiveOffsetsBuilder.appendInt(positiveTotal);
                negativeOffsetsBuilder.appendInt(negativeTotal);
            }
            scales = scalesBuilder.build();
            releasables.add(scales);
            zeroCounts = zeroCountsBuilder.build();
            releasables.add(zeroCounts);
            zeroThresholds = zeroThresholdsBuilder.build();
            releasables.add(zeroThresholds);
            positiveOffsets = positiveOffsetsBuilder.build();
            releasables.add(positiveOffsets);
            negativeOffsets = negativeOffsetsBuilder.build();
            releasables.add(negativeOffsets);
            positiveIndices = positiveIndicesBuilder.build();
            releasables.add(positiveIndices);
            positiveCounts = positiveCountsBuilder.build();
            releasables.add(positiveCounts);
            negativeIndices = negativeIndicesBuilder.build();
            releasables.add(negativeIndices);
            negativeCounts = negativeCountsBuilder.build();
            releasables.add(negativeCounts);
        }

        addSimpleFieldNodes(block, asList, nodes);
        if (asList) {
            addListOffsets(bufs, bufWriters, block);
        }
        accumulateVectorValidity(bufs, bufWriters, block, asList);

        nodes.add(new ArrowFieldNode(items, 0)); // scale
        addIntChild(bufs, bufWriters, scales);

        addDoubleSubBlockChild(block, block.getSumBlock(), asList, items, nodes, bufs, bufWriters, releasables);
        addDoubleSubBlockChild(block, block.getMinBlock(), asList, items, nodes, bufs, bufWriters, releasables);
        addDoubleSubBlockChild(block, block.getMaxBlock(), asList, items, nodes, bufs, bufWriters, releasables);

        nodes.add(new ArrowFieldNode(items, 0)); // zero
        nodes.add(new ArrowFieldNode(items, 0)); // zero.count
        nodes.add(new ArrowFieldNode(items, 0)); // zero.threshold
        addEmptyValidity(bufs, bufWriters); // zero struct
        addLongChild(bufs, bufWriters, zeroCounts);
        addDoubleChild(bufs, bufWriters, zeroThresholds);

        addBucketNodes(nodes, items, positiveIndices.getPositionCount());
        addBucketBuffers(bufs, bufWriters, positiveOffsets, positiveIndices, positiveCounts);

        addBucketNodes(nodes, items, negativeIndices.getPositionCount());
        addBucketBuffers(bufs, bufWriters, negativeOffsets, negativeIndices, negativeCounts);
    }

    private static int appendBuckets(BucketIterator buckets, LongVector.Builder indices, LongVector.Builder counts, int total) {
        while (buckets.hasNext()) {
            indices.appendLong(buckets.peekIndex());
            counts.appendLong(buckets.peekCount());
            total = Math.addExact(total, 1);
            buckets.advance();
        }
        return total;
    }

    private static void addBucketNodes(List<ArrowFieldNode> nodes, int positions, int buckets) {
        nodes.add(new ArrowFieldNode(positions, 0)); // bucket struct
        nodes.add(new ArrowFieldNode(positions, 0)); // indices list
        nodes.add(new ArrowFieldNode(buckets, 0)); // indices
        nodes.add(new ArrowFieldNode(positions, 0)); // counts list
        nodes.add(new ArrowFieldNode(buckets, 0)); // counts
    }

    private void addBucketBuffers(
        List<ArrowBuf> bufs,
        List<BufWriter> bufWriters,
        IntVector offsets,
        LongVector indices,
        LongVector counts
    ) {
        addEmptyValidity(bufs, bufWriters); // bucket struct
        addNonNullableListBuffers(bufs, bufWriters, offsets, Long.BYTES, out -> writeLongs(out, indices));
        addNonNullableListBuffers(bufs, bufWriters, offsets, Long.BYTES, out -> writeLongs(out, counts));
    }

    /**
     * Converts a nullable {@code float64} child ({@code sum}, {@code min}, or {@code max}) backed by an
     * {@link ExponentialHistogramBlock} sub-block.
     * <p>
     * When {@code asList} is {@code false}, the parent block is single-valued (or a {@code ConstantNullBlock}), so the
     * sub-block has one position per parent position and is delegated directly to {@link ScalarArrowFormatters.AsFloat64}.
     * In list mode, null parent positions are omitted from the struct items while non-null empty histograms still
     * contribute null sub-block entries.
     */
    private void addDoubleSubBlockChild(
        ExponentialHistogramBlock parentBlock,
        DoubleBlock subBlock,
        boolean asList,
        int items,
        List<ArrowFieldNode> nodes,
        List<ArrowBuf> bufs,
        List<BufWriter> bufWriters,
        List<Releasable> releasables
    ) {
        if (asList == false) {
            if (subBlock.getPositionCount() != parentBlock.getPositionCount()) {
                throw new IllegalStateException(
                    "Expected exponential histogram sub-block with ["
                        + parentBlock.getPositionCount()
                        + "] positions, got ["
                        + subBlock.getPositionCount()
                        + "]"
                );
            }
            doubleFormatter.convert(subBlock, false, nodes, bufs, bufWriters, releasables);
            return;
        }
        // In list mode, null parent positions are omitted from the struct items. Each null parent position contributes one null
        // entry to `subBlock`, and each non-null empty histogram contributes one null entry, so the difference is exact.
        int absentCount = subBlock.nullValuesCount() - parentBlock.nullValuesCount();
        assert absentCount >= 0 && absentCount <= items
            : "Unexpected absent count [" + absentCount + "] for [" + items + "] histogram items";
        nodes.add(new ArrowFieldNode(items, absentCount));
        if (absentCount == 0) {
            addEmptyValidity(bufs, bufWriters);
        } else {
            bufs.add(sizeHandle(bitSetLength(items)));
            bufWriters.add(out -> {
                if (subBlock.areAllValuesNull()) {
                    return writeAllFalseValidity(out, items);
                }
                BitPacker valid = new BitPacker(out);
                Items cursor = new Items(parentBlock, true);
                while (cursor.next()) {
                    valid.add(subBlock.isNull(cursor.valueIndex()) == false);
                }
                return valid.finish();
            });
        }
        long bytes = (long) items * Double.BYTES;
        bufs.add(sizeHandle(bytes));
        bufWriters.add(out -> {
            if (subBlock.areAllValuesNull()) {
                return writeZeroes(out, bytes);
            }
            Items cursor = new Items(parentBlock, true);
            while (cursor.next()) {
                int index = cursor.valueIndex();
                if (subBlock.isNull(index)) {
                    out.writeDoubleLE(0);
                } else {
                    out.writeDoubleLE(subBlock.getDouble(subBlock.getFirstValueIndex(index)));
                }
            }
            return bytes;
        });
    }

    private void addIntChild(List<ArrowBuf> bufs, List<BufWriter> bufWriters, IntVector values) {
        addEmptyValidity(bufs, bufWriters);
        int count = values.getPositionCount();
        long bytes = (long) count * Integer.BYTES;
        bufs.add(sizeHandle(bytes));
        bufWriters.add(out -> {
            for (int i = 0; i < count; i++) {
                out.writeIntLE(values.getInt(i));
            }
            return bytes;
        });
    }

    private void addLongChild(List<ArrowBuf> bufs, List<BufWriter> bufWriters, LongVector values) {
        addEmptyValidity(bufs, bufWriters);
        long bytes = (long) values.getPositionCount() * Long.BYTES;
        bufs.add(sizeHandle(bytes));
        bufWriters.add(out -> writeLongs(out, values));
    }

    private void addDoubleChild(List<ArrowBuf> bufs, List<BufWriter> bufWriters, DoubleVector values) {
        addEmptyValidity(bufs, bufWriters);
        int count = values.getPositionCount();
        long bytes = (long) count * Double.BYTES;
        bufs.add(sizeHandle(bytes));
        bufWriters.add(out -> {
            for (int i = 0; i < count; i++) {
                out.writeDoubleLE(values.getDouble(i));
            }
            return bytes;
        });
    }

    private static long writeLongs(RecyclerBytesStreamOutput out, LongVector values) throws IOException {
        int count = values.getPositionCount();
        for (int i = 0; i < count; i++) {
            out.writeLongLE(values.getLong(i));
        }
        return (long) count * Long.BYTES;
    }
}
