/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefIterator;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.util.FeatureFlag;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.simdjson.JsonDocumentParser;
import org.elasticsearch.simdjson.JsonParsingException;
import org.elasticsearch.simdjson.SimdJsonParserPool;
import org.elasticsearch.simdjson.SimdJsonSupport;
import org.elasticsearch.sourcebatch.LeafSink;
import org.elasticsearch.sourcebatch.SourceBatchEncodeHelper;
import org.elasticsearch.sourcebatch.SourceBatchEncoder;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.transport.BytesRefRecycler;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentString;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Encodes XContentType documents into {@link EscfBatch}es (Elasticsearch Column Format), accumulating one
 * column per leaf field. Numbers upcast aggressively (JSON int/long → {@code long}, float/double →
 * {@code double});
 * A floating-point value whose spelling is not the canonical {@code Double.toString}
 * rendering keeps that spelling next to the double, so string consumers such as {@code keyword}
 * sub-fields index what the client wrote.
 * A type conflict or an explicit null promotes the column to
 * {@link EscfColumnKind#UNION}. Fixed primitive arrays are stored in a columnar list layout;
 * other arrays (heterogeneous, nested, object-bearing) are stored inline on a union column.
 *
 * <p>This class is the x-content frontend: it walks an {@link XContentParser}, populates an
 * {@link EscfRowBuffer}, and delegates all column-building to the shared {@link EscfBatchBuilder}
 * backend. Implements {@link SourceBatchEncoder}. Single-partition convenience:
 * {@link #encode(List, XContentType)}.
 *
 * <p><strong>Parser dispatch:</strong>
 * <ol>
 *   <li>JSON, no larger than {@link JsonDocumentParser#maxDocumentBytes()}, and
 *       {@link #isSimdEnabled()}: this thread's {@link JsonDocumentParser} (native SIMD stage 1 +
 *       fused stage 2/walk). Falls back to Jackson on any failure during the walk. String values the walk
 *       stages without reading are checked when {@link #commitScratchTo} copies them, which throws if one
 *       is malformed.</li>
 *   <li>Otherwise: Jackson stream parser.</li>
 * </ol>
 */
public final class EscfEncoder implements SourceBatchEncoder {

    private static final Logger logger = LogManager.getLogger(EscfEncoder.class);

    /**
     * Feature flag for the simdjson-backed ESCF JSON encode path. In snapshot builds it defaults
     * to enabled; in release builds it defaults to disabled and can be turned on with
     * {@code -Des.simdjson_escf_feature_flag_enabled=true}.
     */
    static final FeatureFlag SIMDJSON_ESCF_FEATURE_FLAG = new FeatureFlag("simdjson_escf");

    private final EscfBatchBuilder backend;

    /**
     * This thread's shared parser, or {@code null} when the SIMD path is unavailable or switched
     * off. Resolved once here rather than per document; safe because an encoder is used only on the
     * thread that created it (a bulk's coordinating pass is synchronous and single-threaded).
     */
    @Nullable
    private final JsonDocumentParser docParser;

    /**
     * Staging area for sources that are not array-backed, allocated on first need. Owned by this
     * encoder rather than shared per-thread, so its contents cannot be clobbered by another
     * encoder running on the same thread.
     */
    private byte[] scratch;

    /**
     * Where the canonical rendering of a floating-point value is written, to compare it with the value's token and
     * find out whether the token has to be stored as the value's spelling. One buffer serves every value of every
     * document, since a {@code String} per value was most of what a floating-point value allocated. Like
     * {@link #scratch}, it is owned by this encoder and so has the one thread of the encoder as its only writer.
     */
    private final StringBuilder doubleBuffer = new StringBuilder(SourceBatchEncodeHelper.MAX_DOUBLE_RENDERING_LENGTH);

    /**
     * The full paths of the fields whose array elements are parsed straight to float (see
     * {@link SourceBatchEncodeHelper#packArray(XContentParser, SourceBatchEncodeHelper.ArrayScratch, boolean, StringBuilder)});
     * empty when the caller knows none, in which case paths are not tracked at all.
     */
    private final Set<String> floatElementPaths;

    /**
     * Whether the arrays at {@link #floatElementPaths} are kept in 4-byte {@link EscfColumnKind#FLOAT} children instead of
     * 8-byte {@code DOUBLE} ones. Only when every node that may read the batch supports that child kind.
     */
    private final boolean floatArrayColumns;

    /** Element buffers reused by every top-level array this encoder packs on the Jackson path. */
    private final SourceBatchEncodeHelper.ArrayScratch arrayScratch = new SourceBatchEncodeHelper.ArrayScratch();

    /** As {@link #arrayScratch}, for every array of the documents walked directly. */
    private final EscfArrayAccumulators arrayAccumulators = new EscfArrayAccumulators();

    public EscfEncoder() {
        this(BytesRefRecycler.NON_RECYCLING_INSTANCE, true);
    }

    public EscfEncoder(Recycler<BytesRef> recycler) {
        this(recycler, true);
    }

    /**
     * @param allowSimd pass {@code false} to force the Jackson path; used by tests and benchmarks
     *                  to obtain a baseline for differential comparison
     */
    public EscfEncoder(Recycler<BytesRef> recycler, boolean allowSimd) {
        this(recycler, allowSimd, Set.of());
    }

    /**
     * @param floatElementPaths the full paths of the fields whose array elements the row path parses as floats, such as
     *                          {@code float} {@code dense_vector}s. Their number elements are parsed straight to float, so that
     *                          the batch carries the value the row path indexes instead of a double the shard would round a
     *                          second time, and so that each element is parsed once.
     */
    public EscfEncoder(Recycler<BytesRef> recycler, Set<String> floatElementPaths) {
        this(recycler, true, floatElementPaths);
    }

    /**
     * @param allowSimd         pass {@code false} to force the Jackson path; used by tests and benchmarks
     * @param floatElementPaths see {@link #EscfEncoder(Recycler, Set)}
     */
    public EscfEncoder(Recycler<BytesRef> recycler, boolean allowSimd, Set<String> floatElementPaths) {
        this(recycler, allowSimd, floatElementPaths, false);
    }

    /**
     * @param allowSimd         pass {@code false} to force the Jackson path; used by tests and benchmarks
     * @param floatElementPaths see {@link #EscfEncoder(Recycler, Set)}
     * @param floatArrayColumns whether to keep the elements of the arrays at {@code floatElementPaths} in a 4-byte
     *                          {@link EscfColumnKind#FLOAT} child instead of widening them to 8-byte doubles. Pass {@code true}
     *                          only when every node that may read the batch (the shards' primaries and replicas, and any node
     *                          that replays their translogs) supports that child kind.
     */
    public EscfEncoder(Recycler<BytesRef> recycler, boolean allowSimd, Set<String> floatElementPaths, boolean floatArrayColumns) {
        this(recycler, allowSimd, floatElementPaths, new EscfArrayColumns(floatArrayColumns, false));
    }

    /** Creates an encoder that uses the array child kinds supported by all readers. */
    public EscfEncoder(Recycler<BytesRef> recycler, boolean allowSimd, Set<String> floatElementPaths, EscfArrayColumns arrayColumns) {
        this.backend = new EscfBatchBuilder(recycler, arrayColumns.booleans());
        this.docParser = allowSimd && isSimdEnabled() ? SimdJsonParserPool.getDefault().forCurrentThread() : null;
        this.floatElementPaths = Set.copyOf(floatElementPaths);
        this.floatArrayColumns = arrayColumns.floats();
    }

    /** The root path of {@link #flattenObject} when array paths are tracked, or {@code null} when no path needs them. */
    @Nullable
    private String rootPath() {
        return floatElementPaths.isEmpty() ? null : "";
    }

    /** The full path of {@code fieldName} under {@code parentPath}, as a mapping names the field; {@code null} when not tracked. */
    @Nullable
    static String childPath(@Nullable String parentPath, String fieldName) {
        if (parentPath == null) {
            return null;
        }
        return parentPath.isEmpty() ? fieldName : parentPath + "." + fieldName;
    }

    /**
     * Whether the simdjson ESCF encode path may be used at all: {@link #SIMDJSON_ESCF_FEATURE_FLAG} is
     * enabled, the native library is loaded, and the vector API is available.
     */
    public static boolean isSimdEnabled() {
        return SIMDJSON_ESCF_FEATURE_FLAG.isEnabled() && SimdJsonSupport.isSupported();
    }

    public void parseToScratch(BytesReference source, XContentType xContentType) throws IOException {
        parseToScratch(source, xContentType, LeafSink.NO_OP);
    }

    @Override
    public void parseToScratch(BytesReference source, XContentType xContentType, LeafSink sink) throws IOException {
        if (tryDirectWalkSingle(source, xContentType, sink)) {
            return;
        }
        EscfRowBuffer row = backend.beginRow();
        try (XContentParser parser = XContentHelper.createParserNotCompressed(XContentParserConfiguration.EMPTY, source, xContentType)) {
            if (xContentType == XContentType.JSON) {
                parser.allowDuplicateKeys(true);
            }
            parser.nextToken(); // START_OBJECT
            flattenObject(row, parser, parser.nextToken(), sink, rootPath());
            XContentParser.Token trailing = parser.nextToken();
            if (trailing != null) {
                throw new IllegalArgumentException("Malformed content, found extra data after parsing: " + trailing);
            }
        }
        row.finishRow();
    }

    public void encodeToScratch(Map<String, Object> source) throws IOException {
        encodeToScratch(source, LeafSink.NO_OP);
    }

    /**
     * Encodes a document held as a map, as an ingest pipeline leaves it, into the encoder's scratch buffers.
     *
     * <p>The row is the one that serializing the map to JSON and parsing the bytes builds, which is what the caller would
     * otherwise do, without the bytes: {@link EscfMapWalker} reports the map to the handler that the direct walk of JSON
     * reports to. A map that it does not walk, because of a value of a type that it does not know, is serialized and
     * parsed instead, so this accepts what serializing accepts and fails where it fails. What the sink throws to abandon
     * a document is let through, after the sink is reset. The encoder then holds nothing of the row of that document; the
     * columns that the document added stay, as they do when the bytes of a document fail to parse.
     *
     * <p>The SIMD path is not applicable to the walk, which has no bytes to parse and does not depend on that path being
     * enabled. Only a map that is serialized instead may take it, as any other bytes may.
     *
     * <p>In raw-text mode, the text of a number or a boolean is how Java renders the value, there being no source bytes.
     *
     * <p>A map that contains itself is not checked for, and fails as serializing it does, for being nested too deep.
     */
    public void encodeToScratch(Map<String, Object> source, LeafSink sink) throws IOException {
        final boolean rawTextMode = sink != LeafSink.NO_OP && sink.passRawText();
        try {
            EscfRowBuffer row = backend.beginRow();
            EscfDocumentHandler handler = new EscfDocumentHandler(
                row,
                backend,
                sink,
                rawTextMode,
                floatElementPaths,
                floatArrayColumns,
                doubleBuffer,
                arrayAccumulators
            );
            EscfMapWalker.walk(source, handler, rawTextMode);
            row.finishRow();
            return;
        } catch (EscfMapWalker.UnsupportedValueException | JsonParsingException e) {
            // As when the direct walk of bytes fails: the next beginRow() discards what was written of the row, and
            // the leaves that the sink was told of are reported again.
            sink.reset();
            arrayAccumulators.clear();
            logger.debug("Map walk failed, falling back to serializing the map: [{}]", e.getMessage());
        } catch (RuntimeException e) {
            // Thrown by the sink to abandon the document, most likely, which parsing the bytes would only meet again. The
            // next beginRow() discards what was written of the row. No sink is called inside an array, so clearing the
            // accumulators is for what else may throw there, and only drops references.
            sink.reset();
            arrayAccumulators.clear();
            throw e;
        }
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            builder.map(source, false);
            parseToScratch(BytesReference.bytes(builder), XContentType.JSON, sink);
        }
    }

    /**
     * Attempts to parse a single document using the direct walker (SIMD stage 1 + fused walk).
     * Returns true if successful, false if the document is ineligible or parsing failed
     * (in which case the caller falls back to Jackson).
     */
    private boolean tryDirectWalkSingle(BytesReference source, XContentType xContentType, LeafSink sink) {
        if (docParser == null || xContentType.canonical() != XContentType.JSON || source.length() > docParser.maxDocumentBytes()) {
            return false;
        }

        byte[] buf;
        int offset;
        try {
            if (source.hasArray()) {
                buf = source.array();
                offset = source.arrayOffset();
            } else {
                buf = copyToScratch(source);
                offset = 0;
            }
        } catch (IOException e) {
            return false;
        }
        int len = source.length();

        try {
            EscfRowBuffer row = backend.beginRow();
            boolean rawTextMode = sink != LeafSink.NO_OP && sink.passRawText();
            EscfDocumentHandler handler = new EscfDocumentHandler(
                row,
                backend,
                sink,
                rawTextMode,
                floatElementPaths,
                floatArrayColumns,
                doubleBuffer,
                arrayAccumulators
            );
            docParser.parseDocument(buf, offset, len, handler);
            row.finishRow();
            return true;
        } catch (JsonParsingException e) {
            // The handler may have written part of the row already; the next beginRow() discards it.
            // It may also have reported leaves to the sink, which the Jackson pass reports again.
            sink.reset();
            arrayAccumulators.clear();
            logger.debug(() -> "Direct walk failed, falling back to Jackson: " + e.getMessage());
            return false;
        } catch (RuntimeException e) {
            sink.reset();
            arrayAccumulators.clear();
            logger.warn("Unexpected direct walk failure, falling back to Jackson", e);
            return false;
        }
    }

    /**
     * Copies a non-array-backed source into this encoder's scratch buffer for SIMD parsing.
     * Array-backed sources (including bulk slices with a non-zero {@code arrayOffset()}) are used
     * in place by the caller instead.
     *
     * <p>The returned scratch is only valid until the next call.
     */
    private byte[] copyToScratch(BytesReference source) throws IOException {
        int len = source.length();
        if (scratch == null) {
            scratch = new byte[docParser.maxDocumentBytes()];
        }
        int pos = 0;
        BytesRefIterator it = source.iterator();
        for (BytesRef page = it.next(); page != null; page = it.next()) {
            System.arraycopy(page.bytes, page.offset, scratch, pos, page.length);
            pos += page.length;
        }
        assert pos == len : pos + " != " + len;
        return scratch;
    }

    /**
     * {@inheritDoc}
     *
     * @throws JsonParsingException if a string value staged without reading it is malformed; the row is discarded, and the
     *     partition is left as it was before this call
     */
    @Override
    public int commitScratchTo(int partitionKey) {
        return backend.commit(partitionKey);
    }

    @Override
    public EscfBatch buildPartition(int partitionKey) {
        return backend.buildPartition(partitionKey);
    }

    @Override
    public int docCount(int partitionKey) {
        return backend.docCount(partitionKey);
    }

    @Override
    public boolean hasPartition(int partitionKey) {
        return backend.hasPartition(partitionKey);
    }

    @Override
    public String columnPath(int columnIndex) {
        return backend.columnPath(columnIndex);
    }

    /**
     * Releases the backend and publishes the field names this encoder learned, so other threads can
     * reuse them. The parser itself is owned by the pool and outlives this encoder.
     */
    @Override
    public void close() {
        // The buffer is sized for the longest rendering of a double, so nothing rendered into it may have grown it.
        assert doubleBuffer.capacity() == SourceBatchEncodeHelper.MAX_DOUBLE_RENDERING_LENGTH
            : "the double buffer grew to [" + doubleBuffer.capacity() + "]";
        try {
            if (docParser != null) {
                docParser.publishFieldNames();
            }
        } finally {
            backend.close();
        }
    }

    /** Convenience: encodes all {@code sources} into a single-partition batch. */
    public static EscfBatch encode(List<BytesReference> sources, XContentType xContentType) throws IOException {
        try (EscfEncoder encoder = new EscfEncoder()) {
            for (BytesReference source : sources) {
                encoder.addDocument(source, xContentType, 0);
            }
            return encoder.buildPartition(0);
        }
    }

    /**
     * @param path the full path of the object being flattened, {@code ""} for the root; {@code null} when no path is tracked
     */
    private void flattenObject(
        EscfRowBuffer row,
        XContentParser parser,
        XContentParser.Token firstToken,
        LeafSink sink,
        @Nullable String path
    ) throws IOException {
        XContentParser.Token token = firstToken;
        while (token != XContentParser.Token.END_OBJECT) {
            if (token != XContentParser.Token.FIELD_NAME) {
                throw new IllegalStateException("Expected FIELD_NAME but got " + token);
            }
            String fieldName = parser.currentName();
            token = parser.nextToken();

            if (token == XContentParser.Token.START_OBJECT) {
                // Peek inside the object. An empty object is encoded as its own zero-byte KEY_VALUE leaf so
                // it stays distinguishable from an absent field; non-empty objects flatten recursively.
                XContentParser.Token inner = parser.nextToken();
                if (inner == XContentParser.Token.END_OBJECT) {
                    row.emptyObject(fieldName);
                } else {
                    row.startObject(fieldName);
                    flattenObject(row, parser, inner, sink, childPath(path, fieldName));
                    row.endObject();
                }
                token = parser.nextToken();
                continue;
            }

            final boolean firePathSink = sink != LeafSink.NO_OP;
            final boolean rawTextMode = firePathSink && sink.passRawText();
            switch (token) {
                case START_ARRAY -> {
                    final boolean floatElements = path != null && floatElementPaths.contains(childPath(path, fieldName));
                    SourceBatchEncodeHelper.PackedArray arr = SourceBatchEncodeHelper.packArray(
                        parser,
                        arrayScratch,
                        floatElements,
                        doubleBuffer
                    );
                    int colIdx = floatElements && floatArrayColumns
                        ? row.floatArrayField(fieldName, arr.arrayType(), arr.packed())
                        : row.arrayField(fieldName, arr.arrayType(), arr.packed(), arr.lexicalForms());
                    if (firePathSink) {
                        sink.onArrayLeaf(colIdx, backend.columnPath(colIdx));
                    }
                }
                case VALUE_STRING -> {
                    XContentString.UTF8Bytes str = parser.optimizedText().bytes();
                    int colIdx = row.stringField(fieldName, str);
                    if (firePathSink) {
                        sink.onTextPrimitive(colIdx, backend.columnPath(colIdx), SourceValueType.STRING, str);
                    }
                }
                case VALUE_NUMBER -> {
                    XContentParser.NumberType numType = parser.numberType();
                    switch (numType) {
                        case INT, LONG -> {
                            long val = parser.longValue();
                            byte type = (val >= Integer.MIN_VALUE && val <= Integer.MAX_VALUE) ? SourceValueType.INT : SourceValueType.LONG;
                            int colIdx = row.longField(fieldName, val);
                            if (rawTextMode) {
                                sink.onTextPrimitive(colIdx, backend.columnPath(colIdx), type, parser.optimizedText().bytes());
                            } else if (firePathSink) {
                                sink.onLongPrimitive(colIdx, backend.columnPath(colIdx), type, val);
                            }
                        }
                        case FLOAT, DOUBLE -> {
                            String text = parser.text();
                            double val = parser.doubleValue();
                            float fval = (float) val;
                            byte type = ((double) fval == val) ? SourceValueType.FLOAT : SourceValueType.DOUBLE;
                            int colIdx = row.doubleField(fieldName, val, SourceBatchEncodeHelper.lexicalForm(text, val, doubleBuffer));
                            if (rawTextMode) {
                                sink.onTextPrimitive(colIdx, backend.columnPath(colIdx), type, parser.optimizedText().bytes());
                            } else if (firePathSink) {
                                sink.onDoublePrimitive(colIdx, backend.columnPath(colIdx), type, val);
                            }
                        }
                        default -> {
                            XContentString.UTF8Bytes str = parser.optimizedText().bytes();
                            int colIdx = row.stringField(fieldName, str);
                            if (firePathSink) {
                                sink.onTextPrimitive(colIdx, backend.columnPath(colIdx), SourceValueType.STRING, str);
                            }
                        }
                    }
                }
                case VALUE_BOOLEAN -> {
                    boolean v = parser.booleanValue();
                    byte type = v ? SourceValueType.TRUE : SourceValueType.FALSE;
                    int colIdx = row.booleanField(fieldName, v);
                    if (rawTextMode) {
                        sink.onTextPrimitive(colIdx, backend.columnPath(colIdx), type, parser.optimizedText().bytes());
                    } else if (firePathSink) {
                        sink.onBooleanPrimitive(colIdx, backend.columnPath(colIdx), v);
                    }
                }
                case VALUE_NULL -> row.nullField(fieldName);
                default -> throw new IllegalStateException("Unexpected token: " + token);
            }
            token = parser.nextToken();
        }
    }
}
