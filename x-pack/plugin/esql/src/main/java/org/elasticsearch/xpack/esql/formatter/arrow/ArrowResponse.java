/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.formatter.arrow;

import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.vector.compression.NoCompressionCodec;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.arrow.vector.ipc.message.ArrowFieldNode;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.Types.MinorType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.io.stream.BytesStream;
import org.elasticsearch.common.io.stream.RecyclerBytesStreamOutput;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.rest.ChunkedRestResponseBodyPart;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.common.collection.CollectionSchema;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

public class ArrowResponse implements ChunkedRestResponseBodyPart, Releasable {

    public static class Column {
        private final DataType esqlType;
        private final String name;
        @Nullable
        private final List<Map<String, Object>> children;

        public Column(DataType esqlType, String name) {
            this(esqlType, name, null);
        }

        /**
         * A column whose values hold collections of objects with {@code children}, their {@link CollectionSchema#tree}, which the
         * Arrow field carries under {@link BlockArrowFormatter#ESQL_CHILDREN_METADATA}, or {@code null} where its values hold none.
         */
        public Column(DataType esqlType, String name, @Nullable List<Map<String, Object>> children) {
            this.esqlType = esqlType;
            this.name = name;
            this.children = children;
        }
    }

    private record IndexedColumn(Column column, BlockArrowFormatter converter, int blockIndex, boolean asList) {}

    private final List<IndexedColumn> columns;
    private final ArrowResponseState state;
    private Iterator<ResponseSegment> segments;
    private ResponseSegment currentSegment;

    public ArrowResponse(List<Column> columns, List<Page> pages) {
        this(columns, pages, new boolean[columns.size()]);
    }

    /**
     * Builds an Arrow response, omitting columns marked in {@code dropColumns} while retaining their original page block indexes.
     */
    public ArrowResponse(List<Column> columns, List<Page> pages, boolean[] dropColumns) {
        if (columns.size() != dropColumns.length) {
            throw new IllegalArgumentException(
                "Expected one drop-columns entry per column, but got ["
                    + dropColumns.length
                    + "] entries for ["
                    + columns.size()
                    + "] columns"
            );
        }
        this.state = new ArrowResponseState();
        List<IndexedColumn> indexedColumns = new ArrayList<>(columns.size());
        for (int blockIndex = 0; blockIndex < columns.size(); blockIndex++) {
            if (dropColumns[blockIndex] == false) {
                Column column = columns.get(blockIndex);
                BlockArrowFormatter.Factory factory = ESQL_FORMATTERS.get(column.esqlType);
                if (factory == null) {
                    throw new IllegalArgumentException(
                        "ES|QL type [" + column.esqlType.outputType() + "] is not supported by the Arrow format"
                    );
                }
                BlockArrowFormatter converter = factory.create(state);
                boolean asList = converter.alwaysList();
                if (asList == false) {
                    for (Page page : pages) {
                        if (converter.isMultivalued(column.name, page.getBlock(blockIndex))) {
                            asList = true;
                            break;
                        }
                    }
                }
                indexedColumns.add(new IndexedColumn(column, converter, blockIndex, asList));
            }
        }
        this.columns = List.copyOf(indexedColumns);

        currentSegment = new SchemaResponse(this);
        List<ResponseSegment> rest = new ArrayList<>(pages.size());

        for (Page page : pages) {
            rest.add(new PageResponse(this, page));
        }

        rest.add(new EndResponse(this));
        segments = rest.iterator();
    }

    @Override
    public boolean isPartComplete() {
        return currentSegment == null;
    }

    @Override
    public boolean isLastPart() {
        // Even if sent in chunks, the entirety of ESQL data is available, so it's single (chunked) part
        return true;
    }

    @Override
    public void getNextPart(ActionListener<ChunkedRestResponseBodyPart> listener) {
        listener.onFailure(new IllegalStateException("no continuations available"));
    }

    @Override
    public ReleasableBytesReference encodeChunk(int sizeHint, Recycler<BytesRef> recycler) throws IOException {
        try {
            return currentSegment.encodeChunk(sizeHint, recycler);
        } finally {
            if (currentSegment.isDone()) {
                currentSegment = segments.hasNext() ? segments.next() : null;
            }
        }
    }

    @Override
    public String getResponseContentTypeString() {
        return ArrowFormat.CONTENT_TYPE;
    }

    @Override
    public void close() {
        currentSegment = null;
        segments = null;
        state.close();
    }

    /**
     * An Arrow response is composed of different segments, each being a set of chunks:
     * the schema header, the data buffers, and the trailer.
     */
    protected abstract static class ResponseSegment {

        protected final ArrowResponse response;

        ResponseSegment(ArrowResponse response) {
            this.response = response;
        }

        public final ReleasableBytesReference encodeChunk(int sizeHint, Recycler<BytesRef> recycler) throws IOException {
            RecyclerBytesStreamOutput output = new RecyclerBytesStreamOutput(recycler);
            try {
                encodeChunk(sizeHint, output);
                BytesReference ref = output.bytes();
                RecyclerBytesStreamOutput closeRef = output;
                output = null;
                ReleasableBytesReference result = new ReleasableBytesReference(ref, () -> Releasables.closeExpectNoException(closeRef));
                return result;
            } finally {
                Releasables.closeExpectNoException(output);
            }
        }

        protected abstract void encodeChunk(int sizeHint, RecyclerBytesStreamOutput out) throws IOException;

        protected abstract boolean isDone();

        /**
         * Adapts a {@link BytesStream} so that Arrow can write to it.
         */
        protected static WritableByteChannel arrowOut(BytesStream output) {
            return new WritableByteChannel() {
                @Override
                public int write(ByteBuffer byteBuffer) throws IOException {
                    if (byteBuffer.hasArray() == false) {
                        throw new AssertionError("only implemented for array backed buffers");
                    }
                    int length = byteBuffer.remaining();
                    output.write(byteBuffer.array(), byteBuffer.arrayOffset() + byteBuffer.position(), length);
                    byteBuffer.position(byteBuffer.position() + length);
                    assert byteBuffer.hasRemaining() == false;
                    return length;
                }

                @Override
                public boolean isOpen() {
                    return true;
                }

                @Override
                public void close() {}
            };
        }
    }

    /**
     * Header part of the Arrow response containing the dataframe schema.
     *
     * @see <a href="https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format">IPC Streaming Format</a>
     */
    private static class SchemaResponse extends ResponseSegment {

        private boolean done = false;

        SchemaResponse(ArrowResponse response) {
            super(response);
        }

        @Override
        public boolean isDone() {
            return done;
        }

        @Override
        protected void encodeChunk(int sizeHint, RecyclerBytesStreamOutput out) throws IOException {
            WriteChannel arrowOut = new WriteChannel(arrowOut(out));
            MessageSerializer.serialize(arrowOut, arrowSchema());
            done = true;
        }

        private Schema arrowSchema() {
            return new Schema(
                response.columns.stream()
                    .map(c -> withChildren(arrowField(c.converter(), c.column().name, c.asList()), c.column().children))
                    .toList()
            );
        }

        private static Field withChildren(Field field, @Nullable List<Map<String, Object>> children) {
            if (children == null) {
                return field;
            }
            FieldType type = field.getFieldType();
            Map<String, String> metadata = new HashMap<>(type.getMetadata());
            try (XContentBuilder json = JsonXContent.contentBuilder()) {
                metadata.put(BlockArrowFormatter.ESQL_CHILDREN_METADATA, Strings.toString(json.value(children)));
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return new Field(
                field.getName(),
                new FieldType(type.isNullable(), type.getType(), type.getDictionary(), metadata),
                field.getChildren()
            );
        }
    }

    /**
     * Builds the field used on the wire, also shared with the generated type reference.
     */
    static Field arrowField(BlockArrowFormatter formatter, String name, boolean multivalued) {
        var field = formatter.arrowField(name);
        if (multivalued == false) {
            return field;
        }
        // A variable-sized list is a vector of offsets and a child vector of values.
        // See https://arrow.apache.org/docs/format/Columnar.html#variable-size-list-layout
        var fieldType = field.getFieldType();
        // Copy the ES|QL type metadata at the list level.
        var listMetadata = Map.of(
            BlockArrowFormatter.ESQL_TYPE_METADATA,
            fieldType.getMetadata().get(BlockArrowFormatter.ESQL_TYPE_METADATA)
        );
        var listType = new FieldType(true, MinorType.LIST.getType(), null, listMetadata);
        // List elements are non-nullable: neither ES|QL multivalues nor vector coordinates contain nulls.
        var valueType = new FieldType(false, fieldType.getType(), fieldType.getDictionary(), fieldType.getMetadata());
        // The nested vector is named "$data$", following what the Arrow/Java library does.
        return new Field(name, listType, List.of(new Field("$data$", valueType, field.getChildren())));
    }

    /**
     * Page response segment: write an ES|QL page as an Arrow RecordBatch
     */
    private static class PageResponse extends ResponseSegment {
        private final Page page;
        private boolean done = false;

        PageResponse(ArrowResponse response, Page page) {
            super(response);
            this.page = page;
        }

        @Override
        public boolean isDone() {
            return done;
        }

        @Override
        protected void encodeChunk(int sizeHint, RecyclerBytesStreamOutput out) throws IOException {
            // An Arrow record batch consists of:
            // - fields metadata, giving the number of items and the number of null values for each field
            // - data buffers for each field. The number of buffers for a field depends on its type, e.g.:
            // - for primitive types, there's a validity buffer (for nulls) and a value buffer.
            // - for strings, there's a validity buffer, an offsets buffer and a data buffer
            // See https://arrow.apache.org/docs/format/Columnar.html#recordbatch-message

            response.state.startPage();

            // Field metadata
            List<ArrowFieldNode> nodes = new ArrayList<>(response.columns.size());

            // Buffers added to the record batch. They're used to track data size so that Arrow can compute offsets
            // but contain no data. Actual writing will be done by the bufWriters. This avoids having to deal with
            // Arrow's memory management, and in the future will allow direct write from ESQL block vectors.
            List<ArrowBuf> bufs = new ArrayList<>(response.columns.size() * 2);

            // Closures that will actually write a Block's data. Maps 1:1 to `bufs`.
            List<BlockArrowFormatter.BufWriter> bufWriters = new ArrayList<>(response.columns.size() * 2);

            // Resources captured by deferred buffer writers.
            List<Releasable> releasables = new ArrayList<>();

            // Give Arrow a WriteChannel that will iterate on `bufWriters` when requested to write a buffer.
            WriteChannel arrowOut = new WriteChannel(arrowOut(out)) {
                int bufIdx = 0;
                long extraPosition = 0;

                @Override
                public void write(ArrowBuf buffer) throws IOException {
                    var len = bufWriters.get(bufIdx++).write(out);
                    // Consistency check
                    if (len != buffer.writerIndex()) {
                        throw new IllegalStateException(
                            "Buffer [" + (bufIdx - 1) + "]: wrote [" + len + "] bytes, but expected [" + buffer.writerIndex() + "]"
                        );
                    }
                    extraPosition += len;
                }

                @Override
                public long getCurrentPosition() {
                    return super.getCurrentPosition() + extraPosition;
                }

                @Override
                public long align() throws IOException {
                    int trailingByteSize = (int) (getCurrentPosition() % 8);
                    if (trailingByteSize != 0) { // align on 8 byte boundaries
                        return writeZeros(8 - trailingByteSize);
                    }
                    return 0;
                }
            };

            try {
                // Create Arrow buffers for each of the blocks in this page
                for (IndexedColumn indexedColumn : response.columns) {
                    var converter = indexedColumn.converter();

                    Block block = page.getBlock(indexedColumn.blockIndex());
                    converter.convert(block, indexedColumn.asList(), nodes, bufs, bufWriters, releasables);
                }

                // Consistency check
                if (bufs.size() != bufWriters.size()) {
                    throw new IllegalStateException(
                        "Inconsistent Arrow buffers: [" + bufs.size() + "] buffers and [" + bufWriters.size() + "] writers"
                    );
                }

                // Formatters must not create Arrow buffers that own memory, which Elasticsearch can't account for: they are all
                // size-only handles.
                assert bufs.stream().allMatch(buf -> buf.capacity() == 0 && buf.getReferenceManager() == null)
                    : "Arrow buffers of a record batch must only have a size";

                // Create the batch and serialize it
                ArrowRecordBatch batch = new ArrowRecordBatch(
                    page.getPositionCount(),
                    nodes,
                    bufs,
                    NoCompressionCodec.DEFAULT_BODY_COMPRESSION,
                    true, // align buffers
                    false // retain buffers
                );
                MessageSerializer.serialize(arrowOut, batch);
            } finally {
                Releasables.close(releasables);
            }

            done = true; // one day we should respect sizeHint here. kindness.
        }
    }

    /**
     * Trailer segment: write the Arrow end of stream marker
     */
    private static class EndResponse extends ResponseSegment {
        private boolean done = false;

        private EndResponse(ArrowResponse response) {
            super(response);
        }

        @Override
        public boolean isDone() {
            return done;
        }

        @Override
        protected void encodeChunk(int sizeHint, RecyclerBytesStreamOutput out) throws IOException {
            ArrowStreamWriter.writeEndOfStream(new WriteChannel(arrowOut(out)), IpcOption.DEFAULT);
            done = true;
        }
    }

    /**
     * Factories of the formatters for every ES|QL type. Formatters hold state, so a response creates its own, one per column.
     */
    static final EnumMap<DataType, BlockArrowFormatter.Factory> ESQL_FORMATTERS;

    static {
        ESQL_FORMATTERS = new EnumMap<>(DataType.class);
        for (var type : DataType.values()) {
            var factory = formatterFactory(type);
            assert (factory != null) == DataType.isRepresentableInOutput(type)
                : "Unexpected Arrow formatter registration for [" + type + "]";
            if (factory != null) {
                ESQL_FORMATTERS.put(type, factory);
            }
        }
    }

    /**
     * A formatter for a type, with a state of its own. For tests, a response creates its formatters with a shared state.
     */
    static BlockArrowFormatter newFormatter(DataType type) {
        BlockArrowFormatter.Factory factory = ESQL_FORMATTERS.get(type);
        if (factory == null) {
            throw new IllegalArgumentException("ES|QL type [" + type.outputType() + "] is not supported by the Arrow format");
        }
        return factory.create(new ArrowResponseState());
    }

    /**
     * Formatter factories for every ES|QL response type. Returns null for types excluded by
     * {@link DataType#isRepresentableInOutput(DataType)}.
     */
    private static BlockArrowFormatter.Factory formatterFactory(DataType type) {
        // Explicitly list every unsupported type so that compilation fails when we add a new type and must take care of it.
        //
        // For reference:
        // - DataType: list of ESQL data types (not all are present in outputs)
        // - ResponseValueUtils: conversions to a toString-able representation for text output
        // - PositionToXContent: conversions for ESQL JSON output
        return switch (type) {
            case UNSUPPORTED, NULL -> state -> new ScalarArrowFormatters.AsNull(state, type);

            case BOOLEAN -> state -> new ScalarArrowFormatters.AsBoolean(state, type);

            case INTEGER, COUNTER_INTEGER -> state -> new ScalarArrowFormatters.AsInt32(state, type);
            case LONG, COUNTER_LONG -> state -> new ScalarArrowFormatters.AsInt64(state, type);
            case UNSIGNED_LONG -> state -> new ScalarArrowFormatters.AsFlippedSignInt64(state, type);

            case DOUBLE, COUNTER_DOUBLE -> state -> new ScalarArrowFormatters.AsFloat64(state, type);

            case KEYWORD, TEXT -> state -> new BytesRefArrowFormatter(state, type, MinorType.VARCHAR);

            case DATETIME -> state -> new ScalarArrowFormatters.AsInt64(state, type, MinorType.TIMESTAMPMILLI);
            case DATE_NANOS -> state -> new ScalarArrowFormatters.AsInt64(state, type, MinorType.TIMESTAMPNANO);

            // ip are represented as 16-byte ipv6 addresses. We shorten mapped ipv4 addresses to 4 bytes.
            // Another option would be to use a fixed size binary to avoid the offset array. But with mostly
            // ipv4 addresses it would still be twice as big.
            case IP -> state -> new BytesRefArrowFormatter.AsIp(state, type);

            // Geo types: keep the WKB format (JSON converts to WKT), tagged with the geoarrow.wkb extension type
            case GEO_POINT, GEO_SHAPE, CARTESIAN_POINT, CARTESIAN_SHAPE -> state -> new BytesRefArrowFormatter.AsGeoArrowWkb(state, type);

            // version: convert to string
            case VERSION -> state -> new BytesRefArrowFormatter.TransformedBytesRef(
                state,
                type,
                MinorType.VARCHAR,
                ValueConversions::versionToString
            );

            // _source: json, tagged with the arrow.json extension type
            // TODO: support also CBOR and SMILE with an additional formatting parameter
            case SOURCE -> state -> new BytesRefArrowFormatter.AsJson(state, type);

            case DATE_RANGE -> state -> RangeArrowFormatter.dateRange(state, type);
            case DOUBLE_RANGE -> state -> RangeArrowFormatter.doubleRange(state, type);

            case TSID_DATA_TYPE -> state -> new BytesRefArrowFormatter(state, type, MinorType.VARBINARY);
            case DENSE_VECTOR -> state -> new ScalarArrowFormatters.AsDenseVector(state, type);

            case AGGREGATE_METRIC_DOUBLE -> state -> new AggregateMetricDoubleArrowFormatter(state, type);
            case EXPONENTIAL_HISTOGRAM -> state -> new ExponentialHistogramArrowFormatter(state, type);
            case FLATTENED -> state -> new BytesRefArrowFormatter.AsJson(state, type);
            // nested: the json array of the nested objects of the row, which the coordinator wrote
            case NESTED -> state -> new BytesRefArrowFormatter.AsJson(state, type, (value, scratch) -> value);
            // Geo grid cells don't fit in GeoArrow. Geohash and geohex are output as their long block value.
            // Geohash uses all 64 bits (60 bits of hash + 4 bits of level), so it's output as unsigned.
            // Geohex never sets bit 63, so signed int64 is fine.
            // Geotile is output as a struct with zoom, x and y fields.
            case GEOHASH -> state -> new ScalarArrowFormatters.AsInt64(state, type, MinorType.UINT8);
            case GEOHEX -> state -> new ScalarArrowFormatters.AsInt64(state, type);
            case GEOTILE -> state -> new GeoTileArrowFormatter(state, type);
            case HISTOGRAM -> state -> new HistogramArrowFormatter(state, type);
            case TDIGEST -> state -> new TDigestArrowFormatter(state, type);

            // Types that should not appear in ESQL outputs
            case SHORT -> null;
            case BYTE -> null;
            case FLOAT -> null;
            case HALF_FLOAT -> null;
            case SCALED_FLOAT -> null;
            case OBJECT -> null;
            case DATE_PERIOD -> null;
            case TIME_DURATION -> null;
            case DOC_DATA_TYPE -> null;
            case PARTIAL_AGG -> null;
            case TIME_SERIES_METADATA_DATA_TYPE -> null;
        };
    }
}
