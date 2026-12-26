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
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.TDigestBlock;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.xpack.core.analytics.mapper.EncodedTDigest;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.util.List;

/**
 * Conversion of TDigestBlocks to an Arrow struct
 * {@code Struct(min: float64, max: float64, sum: float64, centroids: List<float64>, counts: List<int64>)}.
 * <p>
 * The struct is null for a missing digest. An empty digest is a valid struct with empty lists. {@code min}, {@code max}
 * and {@code sum} are null when absent (which is the case for empty digests), following the Arrow convention that NaN
 * is a value and missing data is null. The lists are never null. The number of samples in the digest is not a field,
 * as it is the sum of {@code counts}.
 * <p>
 * T-Digests are always single-valued, so columns of this type are never encoded as Arrow lists.
 */
class TDigestArrowFormatter extends BlockArrowFormatter {
    private final ScalarArrowFormatters.AsFloat64 doubleFormatter;
    private final DataType esqlType;

    TDigestArrowFormatter(ArrowResponseState state, DataType esqlType) {
        super(state, esqlType, Types.MinorType.STRUCT);
        this.doubleFormatter = new ScalarArrowFormatters.AsFloat64(state, DataType.DOUBLE);
        this.esqlType = esqlType;
    }

    @Override
    public Field arrowField(String name) {
        var doubleType = FieldType.nullable(Types.MinorType.FLOAT8.getType());
        return new Field(
            name,
            super.arrowField(name).getFieldType(),
            List.of(
                new Field("min", doubleType, null),
                new Field("max", doubleType, null),
                new Field("sum", doubleType, null),
                nonNullableListField("centroids", Types.MinorType.FLOAT8),
                nonNullableListField("counts", Types.MinorType.BIGINT)
            )
        );
    }

    @Override
    boolean supportsMultivalued() {
        return false;
    }

    @Override
    public boolean isMultivalued(String columnName, Block block) {
        return forbidMultivalued(columnName, esqlType, block);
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
        assert asList == false : "tdigest columns cannot be encoded as Arrow lists";
        TDigestBlock block = (TDigestBlock) b;
        int positions = block.getPositionCount();
        IntVector offsets = centroidOffsets(block, releasables);
        int centroids = offsets.getInt(positions);

        // Struct node and validity
        nodes.add(new ArrowFieldNode(positions, block.nullValuesCount()));
        accumulateVectorValidity(bufs, bufWriters, block, false);

        // min, max, sum: backing sub-blocks are 1:1 with positions on single-valued TDigestBlock (and ConstantNullBlock)
        convertDoubleChild(block.getMinBlock(), positions, nodes, bufs, bufWriters, releasables);
        convertDoubleChild(block.getMaxBlock(), positions, nodes, bufs, bufWriters, releasables);
        convertDoubleChild(block.getSumBlock(), positions, nodes, bufs, bufWriters, releasables);

        // centroids and counts list nodes and buffers
        nodes.add(new ArrowFieldNode(positions, 0)); // centroids list
        nodes.add(new ArrowFieldNode(centroids, 0)); // centroids values
        nodes.add(new ArrowFieldNode(positions, 0)); // counts list
        nodes.add(new ArrowFieldNode(centroids, 0)); // counts values

        addListChild(bufs, bufWriters, block, offsets, Double.BYTES, (out, it) -> out.writeDoubleLE(it.currentMean()));
        addListChild(bufs, bufWriters, block, offsets, Long.BYTES, (out, it) -> out.writeLongLE(it.currentCount()));
    }

    /**
     * Converts a nullable {@code float64} child ({@code min}, {@code max}, or {@code sum}) backed by a
     * {@link TDigestBlock} sub-block.
     * <p>
     * T-Digest columns are single-valued (enforced by {@link #isMultivalued}), so each sub-block has one position per
     * parent position and can be delegated directly to {@link ScalarArrowFormatters.AsFloat64}.
     */
    private void convertDoubleChild(
        DoubleBlock childBlock,
        int expectedPositions,
        List<ArrowFieldNode> nodes,
        List<ArrowBuf> bufs,
        List<BufWriter> bufWriters,
        List<Releasable> releasables
    ) {
        if (childBlock.getPositionCount() != expectedPositions) {
            throw new IllegalStateException(
                "Expected tdigest sub-block with [" + expectedPositions + "] positions, got [" + childBlock.getPositionCount() + "]"
            );
        }
        doubleFormatter.convert(childBlock, false, nodes, bufs, bufWriters, releasables);
    }

    /**
     * Offsets of each position's centroids in the list values, {@code positionCount + 1} entries. Null digests have no centroids.
     */
    private static IntVector centroidOffsets(TDigestBlock block, List<Releasable> releasables) {
        int positions = block.getPositionCount();
        IntVector offsets;
        if (block.areAllValuesNull()) {
            offsets = block.blockFactory().newConstantIntVector(0, positions + 1);
            releasables.add(offsets);
            return offsets;
        }
        // Counting the centroids decodes the digests, which is costly, so offsets are kept to share them between buffers. They are
        // in a vector so that the circuit breaker accounts for the memory they use.
        try (IntVector.Builder builder = block.blockFactory().newIntVectorBuilder(positions + 1)) {
            EncodedTDigest scratch = new EncodedTDigest();
            long total = 0;
            builder.appendInt(0);
            for (int position = 0; position < positions; position++) {
                if (block.isNull(position) == false) {
                    total += block.getEncodedTDigest(block.getFirstValueIndex(position), scratch).centroidCount();
                }
                builder.appendInt(Math.toIntExact(total));
            }
            offsets = builder.build();
        }
        releasables.add(offsets);
        return offsets;
    }

    @FunctionalInterface
    private interface CentroidWriter {
        void write(RecyclerBytesStreamOutput out, EncodedTDigest.CentroidIterator centroid) throws IOException;
    }

    /** A non-nullable list child: no validity buffers (null digests are empty lists), offsets, then the values. */
    private void addListChild(
        List<ArrowBuf> bufs,
        List<BufWriter> bufWriters,
        TDigestBlock block,
        IntVector offsets,
        int itemBytes,
        CentroidWriter itemWriter
    ) {
        int positions = block.getPositionCount();
        addNonNullableListBuffers(bufs, bufWriters, offsets, itemBytes, out -> {
            if (block.areAllValuesNull()) {
                return 0L;
            }
            EncodedTDigest scratch = new EncodedTDigest();
            long bytes = 0;
            for (int position = 0; position < positions; position++) {
                if (block.isNull(position)) {
                    continue;
                }
                var it = block.getEncodedTDigest(block.getFirstValueIndex(position), scratch).centroidIterator();
                while (it.next()) {
                    itemWriter.write(out, it);
                    bytes += itemBytes;
                }
            }
            return bytes;
        });
    }
}
