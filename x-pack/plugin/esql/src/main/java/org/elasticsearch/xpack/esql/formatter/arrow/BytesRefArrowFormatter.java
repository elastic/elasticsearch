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
import org.apache.arrow.vector.types.pojo.ArrowType.ExtensionType;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.bytes.PagedBytesCursor;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.xpack.esql.action.ResponseValueUtils;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiFunction;

/**
 * Conversion of {@link BytesRefBlock}s to variable-size Arrow string or binary vectors.
 */
class BytesRefArrowFormatter extends BlockArrowFormatter {

    BytesRefArrowFormatter(ArrowResponseState state, DataType esqlType, Types.MinorType minorType) {
        super(state, esqlType, minorType);
    }

    protected BytesRefArrowFormatter(
        ArrowResponseState state,
        DataType esqlType,
        Types.MinorType minorType,
        Map<String, String> extraMetadata
    ) {
        super(state, esqlType, minorType, extraMetadata);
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
        BytesRefBlock block = (BytesRefBlock) b;
        addSimpleFieldNodes(block, asList, nodes);

        if (asList) {
            addListOffsets(bufs, bufWriters, block);
        }
        accumulateVectorValidity(bufs, bufWriters, block, asList);

        // Offsets vector
        bufs.add(sizeHandle(offsetVectorByteSize(block, asList)));

        bufWriters.add(out -> writeOffsets(out, block, asList));

        // Data vector
        bufs.add(sizeHandle(dataVectorByteSize(block)));

        bufWriters.add(out -> writeData(out, block));
    }

    private static long offsetVectorByteSize(BytesRefBlock block, boolean asList) {
        return (long) Integer.BYTES * (arrowValueCount(block, asList) + 1L);
    }

    private long writeOffsets(RecyclerBytesStreamOutput out, BytesRefBlock block, boolean asList) throws IOException {
        // The cursor gives a value's length without copying it, which getBytesRef does for values that span storage pages.
        PagedBytesCursor cursor = state.cursor();
        // Without multivalued positions, the value index of a position is the position itself.
        boolean singleValued = block.mayHaveMultivaluedFields() == false;
        int offset = 0;
        out.writeIntLE(offset);
        for (int position = 0; position < block.getPositionCount(); position++) {
            if (block.isNull(position)) {
                if (asList == false) {
                    out.writeIntLE(offset);
                }
                continue;
            }
            assert singleValued == false || block.getFirstValueIndex(position) == position : "single-valued block must be dense";
            int start = singleValued ? position : block.getFirstValueIndex(position);
            int end = singleValued ? position + 1 : start + block.getValueCount(position);
            for (int valueIndex = start; valueIndex < end; valueIndex++) {
                offset = Math.addExact(offset, block.get(valueIndex, cursor).remaining());
                out.writeIntLE(offset);
            }
        }
        return offsetVectorByteSize(block, asList);
    }

    private long writeData(RecyclerBytesStreamOutput out, BytesRefBlock block) throws IOException {
        PagedBytesCursor cursor = state.cursor();
        BytesRef chunk = state.chunk();
        boolean singleValued = block.mayHaveMultivaluedFields() == false;
        long startPosition = out.position();
        for (int position = 0; position < block.getPositionCount(); position++) {
            if (block.isNull(position)) {
                continue;
            }
            assert singleValued == false || block.getFirstValueIndex(position) == position : "single-valued block must be dense";
            int start = singleValued ? position : block.getFirstValueIndex(position);
            int end = singleValued ? position + 1 : start + block.getValueCount(position);
            for (int valueIndex = start; valueIndex < end; valueIndex++) {
                block.get(valueIndex, cursor);
                writeRemaining(out, cursor, chunk);
            }
        }
        return out.position() - startPosition;
    }

    /** Copies what is left of a value straight from the storage pages, as it can span several. */
    private static void writeRemaining(RecyclerBytesStreamOutput out, PagedBytesCursor cursor, BytesRef chunk) {
        while (cursor.remaining() > 0) {
            cursor.readPageChunk(chunk);
            out.writeBytes(chunk.bytes, chunk.offset, chunk.length);
        }
    }

    private long dataVectorByteSize(BytesRefBlock block) {
        // TODO we can probably get the length from the vector without all this sum
        int length = 0;
        PagedBytesCursor cursor = state.cursor();
        boolean singleValued = block.mayHaveMultivaluedFields() == false;
        for (int position = 0; position < block.getPositionCount(); position++) {
            if (block.isNull(position)) {
                continue;
            }
            assert singleValued == false || block.getFirstValueIndex(position) == position : "single-valued block must be dense";
            int start = singleValued ? position : block.getFirstValueIndex(position);
            int end = singleValued ? position + 1 : start + block.getValueCount(position);
            for (int valueIndex = start; valueIndex < end; valueIndex++) {
                // Arrow's 32-bit offsets cap the data buffer at Integer.MAX_VALUE bytes.
                length = Math.addExact(length, block.get(valueIndex, cursor).remaining());
            }
        }
        return length;
    }

    /**
     * IP addresses, stored as 16 bytes, as variable-size binary values where IPv4-mapped addresses are shortened to their 4
     * bytes. Values are shortened as they are written, so a column never needs more than the two small holders it reads them
     * through, whatever the number of rows.
     * <p>
     * The data buffer length and the offsets need every value's length before the data is written, so a value is looked at
     * up to three times. Recognizing a mapped address only reads its first 12 bytes, which is cheaper than keeping the
     * shortened values around.
     */
    static class AsIp extends BytesRefArrowFormatter {

        private static final int IPV6_LENGTH = 16;
        private static final int IPV4_LENGTH = 4;
        /** The last 4 bytes of the 12 bytes in front of an IPv4 address that is mapped to IPv6: two bytes of 0, two of 0xFF. */
        private static final int IPV4_MAPPED_MARKER = 0x0000FFFF;

        /** What to do with the length of every value, in one of the passes over the block that Arrow's layout requires. */
        private enum Pass {
            /** Add up the lengths, to know the size of the data buffer. */
            SIZE,
            /** Write the end offset of every value. */
            OFFSETS,
            /** Write the values. */
            DATA
        }

        AsIp(ArrowResponseState state, DataType esqlType) {
            super(state, esqlType, Types.MinorType.VARBINARY);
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
            BytesRefBlock block = (BytesRefBlock) b;
            addSimpleFieldNodes(block, asList, nodes);

            if (asList) {
                addListOffsets(bufs, bufWriters, block);
            }
            accumulateVectorValidity(bufs, bufWriters, block, asList);

            bufs.add(sizeHandle(offsetVectorByteSize(block, asList)));
            bufWriters.add(out -> pass(Pass.OFFSETS, out, block, asList));

            bufs.add(sizeHandle(dataSize(block, asList)));
            bufWriters.add(out -> pass(Pass.DATA, out, block, asList));
        }

        private long dataSize(BytesRefBlock block, boolean asList) {
            try {
                return pass(Pass.SIZE, null, block, asList);
            } catch (IOException e) {
                throw new AssertionError("this pass doesn't write", e);
            }
        }

        /**
         * Goes over the values of the block, with the length they have once shortened. Returns the size of the data buffer for
         * {@link Pass#SIZE}, and the number of bytes written for the other passes.
         */
        private long pass(Pass pass, RecyclerBytesStreamOutput out, BytesRefBlock block, boolean asList) throws IOException {
            PagedBytesCursor cursor = state.cursor();
            BytesRef chunk = state.chunk();
            boolean singleValued = block.mayHaveMultivaluedFields() == false;
            long startPosition = pass == Pass.DATA ? out.position() : 0;
            int offset = 0;
            if (pass == Pass.OFFSETS) {
                out.writeIntLE(offset);
            }
            for (int position = 0; position < block.getPositionCount(); position++) {
                if (block.isNull(position)) {
                    if (pass == Pass.OFFSETS && asList == false) {
                        out.writeIntLE(offset);
                    }
                    continue;
                }
                assert singleValued == false || block.getFirstValueIndex(position) == position : "single-valued block must be dense";
                int start = singleValued ? position : block.getFirstValueIndex(position);
                int end = singleValued ? position + 1 : start + block.getValueCount(position);
                for (int valueIndex = start; valueIndex < end; valueIndex++) {
                    block.get(valueIndex, cursor);
                    int length = cursor.remaining();
                    // Reading the prefix of the address moves the cursor.
                    boolean ipv6Sized = length == IPV6_LENGTH;
                    boolean shortened = ipv6Sized && skipIpV4MappedPrefix(cursor);
                    switch (pass) {
                        case SIZE -> offset = Math.addExact(offset, shortened ? IPV4_LENGTH : length);
                        case OFFSETS -> {
                            offset = Math.addExact(offset, shortened ? IPV4_LENGTH : length);
                            out.writeIntLE(offset);
                        }
                        case DATA -> {
                            if (ipv6Sized && shortened == false) {
                                block.get(valueIndex, cursor);
                            }
                            writeRemaining(out, cursor, chunk);
                        }
                    }
                }
            }
            return switch (pass) {
                case SIZE -> offset;
                case OFFSETS -> offsetVectorByteSize(block, asList);
                case DATA -> out.position() - startPosition;
            };
        }

        /**
         * Reads the first 12 bytes of a 16 byte address, and tells whether they are those of an IPv4 address mapped to IPv6
         * (see <a href="https://datatracker.ietf.org/doc/html/rfc4291#section-2.5.5.2">RFC 4291</a>), in which case only
         * its 4 last bytes are left to read.
         */
        private static boolean skipIpV4MappedPrefix(PagedBytesCursor cursor) {
            return cursor.readLong() == 0L && cursor.readInt() == IPV4_MAPPED_MARKER;
        }
    }

    /**
     * Conversion of ByteRefs where each value is itself converted to a different format.
     */
    static class TransformedBytesRef extends BytesRefArrowFormatter {

        private final BiFunction<BytesRef, BytesRef, BytesRef> valueConverter;

        /**
         * @param esqlType ESQL data type
         * @param minorType Arrow type
         * @param valueConverter a function that takes (value, scratch) input parameters and returns the transformed value
         */
        TransformedBytesRef(
            ArrowResponseState state,
            DataType esqlType,
            Types.MinorType minorType,
            BiFunction<BytesRef, BytesRef, BytesRef> valueConverter
        ) {
            super(state, esqlType, minorType);
            this.valueConverter = valueConverter;
        }

        protected TransformedBytesRef(
            ArrowResponseState state,
            DataType esqlType,
            Types.MinorType minorType,
            Map<String, String> extraMetadata,
            BiFunction<BytesRef, BytesRef, BytesRef> valueConverter
        ) {
            super(state, esqlType, minorType, extraMetadata);
            this.valueConverter = valueConverter;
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
            if (b.areAllValuesNull()) {
                super.convert(b, asList, nodes, bufs, bufWriters, releasables);
                return;
            }
            BytesRefBlock transformed = transformValues((BytesRefBlock) b);
            releasables.add(transformed);
            super.convert(transformed, asList, nodes, bufs, bufWriters, releasables);
        }

        private BytesRefBlock transformValues(BytesRefBlock block) {
            try (BytesRefBlock.Builder builder = block.blockFactory().newBytesRefBlockBuilder(block.getPositionCount())) {
                BytesRef scratch = new BytesRef();
                for (int position = 0; position < block.getPositionCount(); position++) {
                    if (block.isNull(position)) {
                        builder.appendNull();
                        continue;
                    }
                    int start = block.getFirstValueIndex(position);
                    int end = start + block.getValueCount(position);
                    if (end - start == 1) {
                        if (emptyAsNull()) {
                            BytesRef bytes = block.getBytesRef(start, scratch);
                            if (bytes.length == 0) {
                                builder.appendNull();
                            } else {
                                BytesRef converted = convertValue(block, bytes, scratch);
                                if (converted == null) {
                                    builder.appendNull();
                                } else {
                                    builder.appendBytesRef(converted);
                                }
                            }
                        } else {
                            convertAndAppend(builder, block, start, scratch);
                        }
                    } else if (emptyAsNull()) {
                        appendNonEmptyMultivaluedPosition(builder, block, start, end, scratch);
                    } else {
                        builder.beginPositionEntry();
                        for (int valueIndex = start; valueIndex < end; valueIndex++) {
                            convertAndAppend(builder, block, valueIndex, scratch);
                        }
                        builder.endPositionEntry();
                    }
                }
                return builder.build();
            }
        }

        private void appendNonEmptyMultivaluedPosition(
            BytesRefBlock.Builder builder,
            BytesRefBlock block,
            int start,
            int end,
            BytesRef scratch
        ) {
            boolean opened = false;
            for (int valueIndex = start; valueIndex < end; valueIndex++) {
                BytesRef bytes = block.getBytesRef(valueIndex, scratch);
                if (bytes.length == 0) {
                    continue;
                }
                BytesRef converted = convertValue(block, bytes, scratch);
                if (converted == null) {
                    continue;
                }
                if (opened == false) {
                    builder.beginPositionEntry();
                    opened = true;
                }
                builder.appendBytesRef(converted);
            }
            if (opened) {
                builder.endPositionEntry();
            } else {
                builder.appendNull();
            }
        }

        /** Converts one value of {@code block}, or returns {@code null} for a value with nothing to convert to, which is left out. */
        @Nullable
        protected BytesRef convertValue(BytesRefBlock block, BytesRef value, BytesRef scratch) {
            return valueConverter.apply(value, scratch);
        }

        /**
         * Whether zero-length values must be treated as null/absent rather than passed through unconverted. Needed when an
         * empty value isn't valid for the target type (e.g. {@code arrow.json}). Single empty values become null; in
         * multivalued positions empty elements are skipped, and a position whose elements are all empty becomes null.
         */
        protected boolean emptyAsNull() {
            return false;
        }

        private void convertAndAppend(BytesRefBlock.Builder builder, BytesRefBlock block, int valueIndex, BytesRef scratch) {
            BytesRef bytes = block.getBytesRef(valueIndex, scratch);
            if (bytes.length != 0) {
                bytes = convertValue(block, bytes, scratch);
            }
            builder.appendBytesRef(bytes);
        }
    }

    /**
     * Values stored as xcontent in a {@code BytesRefBlock}, converted to JSON text and exposed as a variable-size string vector
     * tagged with the <a href="https://arrow.apache.org/docs/format/CanonicalExtensions.html#json">{@code arrow.json}</a>
     * Arrow extension type.
     */
    static class AsJson extends TransformedBytesRef {
        static final String ARROW_JSON = "arrow.json";

        AsJson(ArrowResponseState state, DataType esqlType) {
            super(
                state,
                esqlType,
                Types.MinorType.VARCHAR,
                Map.of(
                    ExtensionType.EXTENSION_METADATA_KEY_NAME,
                    ARROW_JSON,
                    // From https://arrow.apache.org/docs/format/CanonicalExtensions.html#json
                    // "Metadata is either an empty string or a JSON string with an empty object. In the future, additional fields may be
                    // added, but they are not required to interpret the array."
                    ExtensionType.EXTENSION_METADATA_KEY_METADATA,
                    ""
                ),
                ValueConversions::sourceToJson
            );
        }

        /** An empty string isn't valid JSON, so it is exposed as null. */
        @Override
        protected boolean emptyAsNull() {
            return true;
        }
    }

    /**
     * Values of a column of the {@link DataType#NESTED} type, exposed as json arrays of their nested objects like {@link AsJson}.
     * Each value is decoded with the {@link BytesRefBlock#blockFactory() block factory} of the block that holds it.
     */
    static class NestedAsJson extends AsJson {
        NestedAsJson(ArrowResponseState state, DataType esqlType) {
            super(state, esqlType);
        }

        @Override
        protected BytesRef convertValue(BytesRefBlock block, BytesRef value, BytesRef scratch) {
            return ResponseValueUtils.nestedToJson(block.blockFactory(), value, ZoneOffset.UTC);
        }
    }

    /**
     * Geometries stored as WKB in a {@code BytesRefBlock}, exposed as a variable-size binary vector tagged with the
     * <a href="https://geoarrow.org/extension-types.html#wkb">{@code geoarrow.wkb}</a> Arrow extension type.
     */
    static class AsGeoArrowWkb extends BytesRefArrowFormatter {
        static final String GEOARROW_WKB = "geoarrow.wkb";

        /**
         * GeoArrow extension metadata for geographic types: the CRS is {@code OGC:CRS84} (WGS 84, longitude/latitude order),
         * given as an authority code.
         */
        private static final String GEO_CRS_METADATA = "{\"crs\":\"OGC:CRS84\",\"crs_type\":\"authority_code\"}";

        AsGeoArrowWkb(ArrowResponseState state, DataType esqlType) {
            super(state, esqlType, Types.MinorType.VARBINARY, extensionMetadata(esqlType));
        }

        /**
         * Geo types declare the CRS as lon/lat. Cartesian types omit the {@code crs}, which GeoArrow defines as "the
         * producer does not have any information about the CRS".
         */
        private static Map<String, String> extensionMetadata(DataType esqlType) {
            boolean geographic = switch (esqlType) {
                case GEO_POINT, GEO_SHAPE -> true;
                case CARTESIAN_POINT, CARTESIAN_SHAPE -> false;
                default -> throw new IllegalArgumentException("Not a WKB geometry type: " + esqlType);
            };
            var metadata = new HashMap<String, String>();
            metadata.put(ExtensionType.EXTENSION_METADATA_KEY_NAME, GEOARROW_WKB);
            // From https://geoarrow.org/extension-types.html
            // "If all metadata keys are omitted, the ARROW:extension:metadata should also be omitted"
            if (geographic) {
                metadata.put(ExtensionType.EXTENSION_METADATA_KEY_METADATA, GEO_CRS_METADATA);
            }
            return metadata;
        }
    }
}
