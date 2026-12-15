/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.index;

import org.elasticsearch.ElasticsearchGenerationException;
import org.elasticsearch.client.internal.Requests;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.ReleasableBytesReference;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.sourcebatch.SourceBatch;
import org.elasticsearch.sourcebatch.SourceRow;
import org.elasticsearch.sourcebatch.SourceRowToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.Map;

/**
 * The {@link IndexSource} is a class which holds the source for an {@link IndexRequest}. This class is designed to encapsulate the source
 * lifecycle and allow the bytes to be accessed and released when reserialized.
 */
public class IndexSource implements Writeable, Releasable {

    private XContentType contentType;
    private BytesReference source;
    // Not serialized currently, set when deserializing the ShardBulkRequest.
    private int rowIndex = -1;
    // Borrowed reference to the shard-level batch when rowIndex >= 0. Not serialized — the batch is transported
    // separately on BulkShardBatch and re-attached on the receiving node.
    private SourceBatch sourceBatch;
    private boolean isClosed = false;

    public IndexSource() {}

    public IndexSource(XContentType contentType, BytesReference source) {
        this.contentType = contentType;
        this.source = source;
    }

    public IndexSource(StreamInput in) throws IOException {
        if (in.readBoolean()) {
            // faster than StreamInput::readEnum, do not replace we read a lot of these instances at times
            contentType = XContentType.ofOrdinal(in.readByte());
        } else {
            contentType = null;
        }
        source = in.readBytesReference();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        assert isClosed == false;
        if (contentType != null) {
            out.writeBoolean(true);
            XContentHelper.writeTo(out, contentType);
        } else {
            out.writeBoolean(false);
        }
        out.writeBytesReference(source);
    }

    public XContentType contentType() {
        assert isClosed == false;
        return contentType;
    }

    public BytesReference bytes() {
        assert isClosed == false;
        return source;
    }

    public boolean hasSource() {
        assert isClosed == false;
        return source != null || rowIndex >= 0;
    }

    public int byteLength() {
        assert isClosed == false;
        return source == null ? 0 : source.length();
    }

    public int rowIndex() {
        assert isClosed == false;
        return rowIndex;
    }

    public boolean hasSourceRow() {
        assert isClosed == false;
        return rowIndex >= 0;
    }

    /**
     * The batch that {@link #rowIndex} is a row of, or {@code null} if {@link #hasSourceRow()} is false. Lets a
     * coordinator tell which batch an item belongs to without going through the name of its target.
     */
    @Nullable
    public SourceBatch sourceBatch() {
        assert isClosed == false;
        return sourceBatch;
    }

    /**
     * Replaces the inline source bytes with an empty reference, records the row index into the shard-level batch,
     * and sets the content type. Use this overload when no prior {@link #source} call has been made.
     */
    public void setSourceRow(SourceBatch batch, int rowIndex, XContentType contentType) {
        this.contentType = contentType;
        setSourceRow(batch, rowIndex);
    }

    /**
     * Replaces the inline source bytes with an empty reference and records the row index into the shard-level batch.
     * The {@link XContentType} is preserved so downstream code can still identify the original content type.
     */
    public void setSourceRow(SourceBatch batch, int rowIndex) {
        assert isClosed == false;
        assert rowIndex >= 0;
        assert batch != null;
        this.source = BytesArray.EMPTY;
        this.rowIndex = rowIndex;
        this.sourceBatch = batch;
    }

    /**
     * Materializes the row referenced by {@link #rowIndex} from the currently attached batch, writes the row back out as inline
     * source bytes in {@link #contentType}, and clears the batch row state. The row is read through {@code rows}, a cursor over the
     * attached batch that the caller walks forward through its items, so that materializing the rows of many items shares one walk
     * over the batch.
     */
    public void ensureInlineSource(SourceBatch.RowCursor rows) throws IOException {
        assert isClosed == false;
        if (rowIndex < 0) {
            return;
        }
        inlineSource(rows.advanceTo(rowIndex));
    }

    private void inlineSource(SourceRow row) throws IOException {
        try (XContentBuilder xcb = XContentFactory.contentBuilder(contentType)) {
            SourceRowToXContent.writeRow(row, sourceBatch.schema(), xcb);
            this.source = BytesReference.bytes(xcb);
        }
        this.rowIndex = -1;
        this.sourceBatch = null;
    }

    public boolean isClosed() {
        return isClosed;
    }

    @Override
    public void close() {
        assert isClosed == false;
        isClosed = true;
        source = null;
        contentType = null;
        rowIndex = -1;
        sourceBatch = null;
    }

    public Map<String, Object> sourceAsMap(boolean includeSourceOnError) {
        assert isClosed == false;
        var parserConfiguration = XContentParserConfiguration.EMPTY.withIncludeSourceOnError(includeSourceOnError);
        return XContentHelper.parseToType(XContentParser::map, source, contentType, parserConfiguration).v2();
    }

    /**
     * Index the Map in {@link Requests#INDEX_CONTENT_TYPE} format
     *
     * @param source The map to index
     */
    public void source(Map<String, ?> source) throws ElasticsearchGenerationException {
        source(source, Requests.INDEX_CONTENT_TYPE);
    }

    /**
     * Index the Map as the provided content type.
     *
     * @param source The map to index
     */
    public void source(Map<String, ?> source, XContentType contentType) throws ElasticsearchGenerationException {
        try {
            XContentBuilder builder = XContentFactory.contentBuilder(contentType);
            builder.map(source);
            source(builder);
        } catch (IOException e) {
            throw new ElasticsearchGenerationException("Failed to generate the source document", e);
        }
    }

    public void source(Map<String, ?> source, XContentType contentType, boolean ensureNoSelfReferences)
        throws ElasticsearchGenerationException {
        try {
            XContentBuilder builder = XContentFactory.contentBuilder(contentType);
            builder.map(source, ensureNoSelfReferences);
            source(builder);
        } catch (IOException e) {
            throw new ElasticsearchGenerationException("Failed to generate the source document", e);
        }
    }

    /**
     * Sets the document source to index.
     * <p>
     * Note, its preferable to either set it using {@link #source(org.elasticsearch.xcontent.XContentBuilder)}
     * or using the {@link #source(byte[], XContentType)}.
     */
    public void source(String source, XContentType xContentType) {
        source(new BytesArray(source), xContentType);
    }

    /**
     * Sets the content source to index.
     */
    public void source(XContentBuilder sourceBuilder) {
        source(BytesReference.bytes(sourceBuilder), sourceBuilder.contentType());
    }

    /**
     * Sets the content source to index using the default content type ({@link Requests#INDEX_CONTENT_TYPE})
     * <p>
     * <b>Note: the number of objects passed to this method must be an even
     * number. Also the first argument in each pair (the field name) must have a
     * valid String representation.</b>
     * </p>
     */
    public void source(Object... source) {
        source(Requests.INDEX_CONTENT_TYPE, source);
    }

    /**
     * Sets the content source to index.
     * <p>
     * <b>Note: the number of objects passed to this method as varargs must be an even
     * number. Also the first argument in each pair (the field name) must have a
     * valid String representation.</b>
     * </p>
     */
    public void source(XContentType xContentType, Object... source) {
        source(getXContentBuilder(xContentType, source));
    }

    /**
     * Returns an XContentBuilder for the given xContentType and source array
     * <p>
     * <b>Note: the number of objects passed to this method as varargs must be an even
     * number. Also the first argument in each pair (the field name) must have a
     * valid String representation.</b>
     * </p>
     */
    public static XContentBuilder getXContentBuilder(XContentType xContentType, Object... source) {
        if (source.length % 2 != 0) {
            throw new IllegalArgumentException("The number of object passed must be even but was [" + source.length + "]");
        }
        if (source.length == 2 && source[0] instanceof BytesReference && source[1] instanceof Boolean) {
            throw new IllegalArgumentException(
                "you are using the removed method for source with bytes and unsafe flag, the unsafe flag"
                    + " was removed, please just use source(BytesReference)"
            );
        }
        try {
            XContentBuilder builder = XContentFactory.contentBuilder(xContentType);
            builder.startObject();
            // This for loop increments by 2 because the source array contains adjacent key/value pairs:
            for (int i = 0; i < source.length; i = i + 2) {
                String field = source[i].toString();
                Object value = source[i + 1];
                builder.field(field, value);
            }
            builder.endObject();
            return builder;
        } catch (IOException e) {
            throw new ElasticsearchGenerationException("Failed to generate", e);
        }
    }

    public void source(ReleasableBytesReference source, XContentType contentType) {
        setSource(source, contentType);
    }

    /**
     * Sets the document to index in bytes form.
     */
    public void source(BytesReference source, XContentType contentType) {
        setSource(source, contentType);
    }

    /**
     * Sets the document to index in bytes form.
     */
    public void source(byte[] source, XContentType contentType) {
        source(source, 0, source.length, contentType);
    }

    /**
     * Sets the document to index in bytes form (assumed to be safe to be used from different
     * threads).
     *
     * @param source The source to index
     * @param offset The offset in the byte array
     * @param length The length of the data
     */
    public void source(byte[] source, int offset, int length, XContentType contentType) {
        source(new BytesArray(source, offset, length), contentType);
    }

    private void setSource(BytesReference source, XContentType contentType) {
        assert isClosed == false;
        this.source = source;
        this.contentType = contentType;
        this.rowIndex = -1;
        this.sourceBatch = null;
    }
}
