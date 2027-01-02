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
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Base class for formatters that serialize ES|QL {@link Block}s into Arrow IPC record-batch buffers. A response has one
 * formatter per column, which share an {@link ArrowResponseState}.
 * <p>
 * Formatters avoid Arrow off-heap allocation by pairing size-only dummy {@link ArrowBuf}s (used by Arrow's
 * {@code MessageSerializer} to compute IPC metadata offsets) with deferred {@link BufWriter} closures that stream
 * block bytes directly into the HTTP response buffer. Any temporary resources created during conversion are registered
 * in {@code releasables} and closed once the batch has been written.
 */
abstract class BlockArrowFormatter {

    static final String ESQL_TYPE_METADATA = "elastic:type";

    private static final byte[] ZERO_BYTES = new byte[4096];

    /**
     * Arrow field types, which are immutable, by ES|QL type. A type is always formatted the same way, so formatters, which
     * there is one of for every column of a response, share them instead of building one each.
     */
    private static final ConcurrentMap<DataType, FieldType> FIELD_TYPES = new ConcurrentHashMap<>();

    /** Shared by the formatters of a response, see {@link ArrowResponseState}. */
    protected final ArrowResponseState state;
    private final FieldType fieldType;

    protected BlockArrowFormatter(ArrowResponseState state, DataType esqlType, Types.MinorType minorType) {
        this(state, esqlType, minorType, Map.of());
    }

    protected BlockArrowFormatter(
        ArrowResponseState state,
        DataType esqlType,
        Types.MinorType minorType,
        Map<String, String> extraMetadata
    ) {
        this.state = state;
        this.fieldType = FIELD_TYPES.computeIfAbsent(esqlType, type -> {
            // Add the exact ESQL type as field metadata
            var meta = new HashMap<>(extraMetadata);
            meta.put(ESQL_TYPE_METADATA, type.outputType());
            return new FieldType(true, minorType.getType(), null, meta);
        });
        assert fieldType.getType().equals(minorType.getType()) && fieldType.getMetadata().entrySet().containsAll(extraMetadata.entrySet())
            : "ES|QL type [" + esqlType + "] was formatted as Arrow type [" + fieldType.getType() + "] before, now as [" + minorType + "]";
    }

    public Field arrowField(String name) {
        return new Field(name, fieldType, null);
    }

    /**
     * Whether this formatter always encodes its values as an Arrow list, even when its blocks contain only single values.
     */
    public boolean alwaysList() {
        return false;
    }

    /**
     * Whether this formatter can encode a column as an Arrow list when its blocks contain multivalued positions.
     */
    boolean supportsMultivalued() {
        return alwaysList() == false;
    }

    /**
     * Whether this block requires its column to be encoded as an Arrow list. The column is a list if any of its blocks
     * returns {@code true}, and the remaining blocks may then not be checked. This is decided before the schema is sent,
     * since the schema can't change once streaming has started.
     * <p>
     * Formatters that can't encode lists must override this to return {@code false}, rejecting blocks that actually
     * contain multivalued positions.
     *
     * @param columnName the column name, for error messages
     * @param block a block of that column
     */
    public boolean isMultivalued(String columnName, Block block) {
        return block.mayHaveMultivaluedFields();
    }

    /**
     * Implementation of {@link #isMultivalued} for types whose values are always single-valued, and that can't be
     * encoded as Arrow lists: returns {@code false}, or throws if the block actually has multivalued positions.
     * <p>
     * {@link Block#mayHaveMultivaluedFields()} can report false positives, which must not reject valid values, so this
     * checks {@link Block#doesHaveMultivaluedFields()}.
     *
     * @param columnName the column name, for error messages
     * @param esqlType the type of the column, for error messages
     * @param block a block of that column
     */
    protected static boolean forbidMultivalued(String columnName, DataType esqlType, Block block) {
        if (block.doesHaveMultivaluedFields()) {
            throw new IllegalArgumentException(
                "Column ["
                    + columnName
                    + "] of ES|QL type ["
                    + esqlType.outputType()
                    + "] has multivalued fields, which the Arrow format does not support for this type"
            );
        }
        return false;
    }

    /** Creates the formatter of a column of a response. */
    @FunctionalInterface
    interface Factory {
        BlockArrowFormatter create(ArrowResponseState state);
    }

    public interface BufWriter {
        long write(RecyclerBytesStreamOutput out) throws IOException;
    }

    /**
     * Add Arrow field nodes and convert a block into Arrow buffers.
     *
     * @param block the ESQL block
     * @param asList whether to encode values as an Arrow list. The encoding is fixed for the column even when a page
     *               contains only single values or nulls.
     * @param nodes Arrow field nodes describing value and null counts
     * @param bufs arrow buffers, used to track sizes
     * @param bufWriters buffer writers, that will do the actual work of writing the data
     * @param releasables resources retained until the deferred buffer writers have completed
     */
    public abstract void convert(
        Block block,
        boolean asList,
        List<ArrowFieldNode> nodes,
        List<ArrowBuf> bufs,
        List<BufWriter> bufWriters,
        List<Releasable> releasables
    );

    /**
     * Add Arrow field nodes for a non-nested type (either a single vector node, or a list node plus its value vector node).
     */
    protected static void addSimpleFieldNodes(Block block, boolean asList, List<ArrowFieldNode> nodes) {
        nodes.add(new ArrowFieldNode(block.getPositionCount(), block.nullValuesCount()));
        if (asList) {
            // Value vector, does not contain nulls.
            nodes.add(new ArrowFieldNode(block.getTotalValueCount(), 0));
        }
    }

    protected static Field nonNullableListField(String name, Types.MinorType itemType) {
        return new Field(
            name,
            new FieldType(false, Types.MinorType.LIST.getType(), null),
            List.of(new Field("$data$", new FieldType(false, itemType.getType(), null), null))
        );
    }

    /**
     * The buffer of a validity bitmap that is left out because all values are valid. It never changes, so all columns of all
     * responses share it.
     */
    private static final ArrowBuf EMPTY_BUFFER = dummyArrowBuf(0);

    private static final BufWriter EMPTY_WRITER = out -> 0;

    protected static void addEmptyValidity(List<ArrowBuf> bufs, List<BufWriter> bufWriters) {
        bufs.add(EMPTY_BUFFER);
        bufWriters.add(EMPTY_WRITER);
    }

    /**
     * Adds the buffers of a list of non-nullable items: validity (left out), offsets, and the validity and values of the items.
     *
     * @param offsets the end offset of every list, preceded by 0. The caller keeps it alive until the buffers are written, and
     *                accounts for it, which is why it is a vector and not an array: it grows with the number of rows.
     */
    protected void addNonNullableListBuffers(
        List<ArrowBuf> bufs,
        List<BufWriter> bufWriters,
        IntVector offsets,
        int itemBytes,
        BufWriter valuesWriter
    ) {
        addEmptyValidity(bufs, bufWriters);
        int offsetCount = offsets.getPositionCount();
        long offsetsBytes = (long) offsetCount * Integer.BYTES;
        bufs.add(sizeHandle(offsetsBytes));
        bufWriters.add(out -> {
            for (int i = 0; i < offsetCount; i++) {
                out.writeIntLE(offsets.getInt(i));
            }
            return offsetsBytes;
        });
        addEmptyValidity(bufs, bufWriters);
        long valuesBytes = (long) offsets.getInt(offsetCount - 1) * itemBytes;
        bufs.add(sizeHandle(valuesBytes));
        bufWriters.add(out -> {
            long written = valuesWriter.write(out);
            assert written == valuesBytes : "Expected " + valuesBytes + " bytes, wrote " + written;
            return written;
        });
    }

    /**
     * Goes over the Arrow items of a block without keeping them: one per position, or one per value if the column is encoded
     * as a list, for formatters of types that Arrow represents as a struct that has a row for each item.
     * <p>
     * {@link #valueIndex} is the index of the item's value in the block, or -1 for a null position.
     */
    protected static final class Items {
        private final Block block;
        private final boolean asList;
        private final int positions;
        private int position = -1;
        private int first;
        private int valueCount;
        private int valueInPosition;
        private int valueIndex;

        protected Items(Block block, boolean asList) {
            this.block = block;
            this.asList = asList;
            this.positions = block.getPositionCount();
        }

        /** Moves to the next item, returns false when there are no more. */
        protected boolean next() {
            if (asList == false) {
                position++;
                if (position >= positions) {
                    return false;
                }
                valueIndex = block.isNull(position) ? -1 : block.getFirstValueIndex(position);
                return true;
            }
            // Null positions have no value, so they have no item.
            while (valueInPosition >= valueCount) {
                position++;
                if (position >= positions) {
                    return false;
                }
                first = block.getFirstValueIndex(position);
                valueCount = block.getValueCount(position);
                valueInPosition = 0;
            }
            valueIndex = first + valueInPosition++;
            return true;
        }

        protected int valueIndex() {
            return valueIndex;
        }
    }

    /**
     * A size-only {@link ArrowBuf} taken from the response, see {@link ArrowResponseState#sizeHandle}. Use this where the
     * formatter has a state, and {@link #dummyArrowBuf} elsewhere.
     */
    protected final ArrowBuf sizeHandle(long size) {
        return state.sizeHandle(size);
    }

    /**
     * Creates a size-only {@link ArrowBuf}, used for size accounting purposes. It must never be given memory: formatters
     * don't allocate Arrow buffers, as Elasticsearch does not account for the off-heap memory they take.
     */
    protected static ArrowBuf dummyArrowBuf(long size) {
        return new ArrowBuf(null, null, 0, 0).writerIndex(size);
    }

    // Length in bytes of a validity buffer
    protected static int bitSetLength(int totalValues) {
        return (int) ((totalValues + 7L) / 8);
    }

    protected static int arrowValueCount(Block block, boolean asList) {
        return asList ? block.getTotalValueCount() : block.getPositionCount();
    }

    protected final void accumulateVectorValidity(List<ArrowBuf> bufs, List<BufWriter> bufWriters, Block b, boolean asList) {
        // For list encoding, validities are output in the parent Arrow List buffer. The values themselves do not contain nulls.
        if (asList || b.mayHaveNulls() == false) {
            // Arrow IPC allows a compact form for "all true" validities using an empty buffer.
            addEmptyValidity(bufs, bufWriters);
            return;
        }

        int valueCount = b.getPositionCount();
        bufs.add(sizeHandle(bitSetLength(valueCount)));
        bufWriters.add(out -> {
            if (b.areAllValuesNull()) {
                return writeAllFalseValidity(out, valueCount);
            } else {
                return writeValidities(out, b);
            }
        });
    }

    protected static long writeAllFalseValidity(RecyclerBytesStreamOutput out, int valueCount) {
        return writeZeroes(out, bitSetLength(valueCount));
    }

    protected static long writeValidities(RecyclerBytesStreamOutput out, Block block) {
        int positionCount = block.getPositionCount();
        BitPacker bits = new BitPacker(out);
        for (int i = 0; i < positionCount; i++) {
            // isNull uses position indices, not value indices.
            bits.add(block.isNull(i) == false);
        }
        return bits.finish();
    }

    /**
     * Writes bits to an Arrow bitmap (least significant bit first) as they are produced, a byte at a time, instead of
     * collecting them in a {@code BitSet} that has to be copied to a {@code byte[]} before it can be written.
     */
    protected static final class BitPacker {
        private final RecyclerBytesStreamOutput out;
        private int current;
        private int bitsInCurrent;
        private long bytesWritten;

        protected BitPacker(RecyclerBytesStreamOutput out) {
            this.out = out;
        }

        protected void add(boolean bit) {
            if (bit) {
                current |= 1 << bitsInCurrent;
            }
            if (++bitsInCurrent == Byte.SIZE) {
                out.writeByte((byte) current);
                bytesWritten++;
                current = 0;
                bitsInCurrent = 0;
            }
        }

        /** Writes the last partial byte, if any, and returns the total number of bytes written. */
        protected long finish() {
            if (bitsInCurrent > 0) {
                out.writeByte((byte) current);
                bytesWritten++;
                current = 0;
                bitsInCurrent = 0;
            }
            return bytesWritten;
        }
    }

    protected static long writeZeroes(RecyclerBytesStreamOutput out, long byteCount) {
        long remaining = byteCount;
        while (remaining > 0) {
            int chunk = (int) Math.min(remaining, ZERO_BYTES.length);
            out.writeBytes(ZERO_BYTES, 0, chunk);
            remaining -= chunk;
        }
        return byteCount;
    }

    protected final void addListOffsets(List<ArrowBuf> bufs, List<BufWriter> bufWriters, Block block) {
        // Add validity buffer
        accumulateVectorValidity(bufs, bufWriters, block, false);

        // Add offsets buffer
        long bufferLen = (long) Integer.BYTES * (block.getPositionCount() + 1L);

        bufs.add(sizeHandle(bufferLen));
        bufWriters.add(out -> {
            int offset = 0;
            out.writeIntLE(offset);
            for (int position = 0; position < block.getPositionCount(); position++) {
                offset = Math.addExact(offset, block.getValueCount(position));
                out.writeIntLE(offset);
            }

            return bufferLen;
        });
    }
}
