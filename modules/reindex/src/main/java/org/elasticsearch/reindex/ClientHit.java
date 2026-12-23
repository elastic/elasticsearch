/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex;

import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.index.SliceIndexing;
import org.elasticsearch.index.mapper.RoutingFieldMapper;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParseException;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;

/**
 * Implementation of {@link PaginatedHitSource.Hit} that wraps a {@link SearchHit} from a local
 * {@link org.elasticsearch.client.internal.Client} search. Shared by scroll-based and PIT-based
 * paginated hit sources. Callers must invoke {@link #release()} when the hit is no longer needed.
 */

class ClientHit implements PaginatedHitSource.Hit {
    private final SearchHit delegate;
    private final BytesReference source;
    private final XContentType sourceType;

    ClientHit(SearchHit delegate) {
        delegate.mustIncRef();
        this.delegate = delegate;
        BytesReference sourceRef = delegate.hasSource() ? delegate.getSourceRef() : null;
        XContentType type = sourceRef != null ? XContentHelper.xContentTypeOfSource(sourceRef) : null;
        if (type != null && XContentHelper.xContentType(sourceRef) == null) {
            // Only the fallback in xContentTypeOfSource recognised this source (YAML stored without its leading "---", or JSON
            // that starts with a comment). The primary rejects a source like that when it is indexed, so hand it on as plain JSON:
            // reindex then copies the document, and update by query rewrites it, instead of failing it.
            BytesReference json = toJson(sourceRef, type);
            if (json != null) {
                sourceRef = json;
                type = XContentType.JSON;
            }
        }
        this.source = sourceRef;
        this.sourceType = type;
    }

    /** Re-encodes the object in {@code source} as JSON, or returns {@code null} if the bytes turn out not to be well-formed. */
    private static BytesReference toJson(BytesReference source, XContentType type) {
        try (
            XContentParser parser = XContentHelper.createParserNotCompressed(XContentParserConfiguration.EMPTY, source, type);
            XContentBuilder builder = XContentFactory.jsonBuilder()
        ) {
            parser.nextToken();
            builder.copyCurrentStructure(parser);
            return BytesReference.bytes(builder);
        } catch (IOException | XContentParseException e) {
            // The type was found from the first token only, so a later syntax error is still possible. Keep the original bytes
            // and let the write fail for this one document, as it would have without the re-encoding.
            return null;
        }
    }

    @Override
    public String getIndex() {
        return delegate.getIndex();
    }

    @Override
    public String getId() {
        return delegate.getId();
    }

    @Override
    public BytesReference getSource() {
        return source;
    }

    @Override
    public XContentType getXContentType() {
        return sourceType;
    }

    @Override
    public long getVersion() {
        return delegate.getVersion();
    }

    @Override
    public long getSeqNo() {
        return delegate.getSeqNo();
    }

    @Override
    public long getPrimaryTerm() {
        return delegate.getPrimaryTerm();
    }

    @Override
    public String getRouting() {
        // A slice-enabled index never exposes _routing; it surfaces the routing value as _slice instead.
        String routing = fieldValue(RoutingFieldMapper.NAME);
        return routing != null ? routing : fieldValue(SliceIndexing.FIELD_NAME);
    }

    @Override
    public boolean isRoutingFromSlice() {
        return fieldValue(RoutingFieldMapper.NAME) == null && fieldValue(SliceIndexing.FIELD_NAME) != null;
    }

    @Override
    public Object[] getSortValues() {
        return delegate.getSortValues();
    }

    private <T> T fieldValue(String fieldName) {
        DocumentField field = delegate.field(fieldName);
        return field == null ? null : field.getValue();
    }

    @Override
    public void release() {
        delegate.decRef();
    }
}
