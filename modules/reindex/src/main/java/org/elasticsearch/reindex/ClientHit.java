/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.reindex;

import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.bytes.CompositeBytesReference;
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
    private static final BytesReference YAML_MARKER = new BytesArray("---\n");

    ClientHit(SearchHit delegate) {
        delegate.mustIncRef();
        this.delegate = delegate;
        BytesReference sourceRef = delegate.hasSource() ? delegate.getSourceRef() : null;
        XContentType type = sourceRef != null ? XContentHelper.xContentTypeOfSource(sourceRef) : null;
        if (type != null && XContentHelper.xContentType(sourceRef) == null) {
            // Only the fallback in xContentTypeOfSource recognised this source: YAML stored without its leading "---", or JSON that
            // starts with a comment. The primary rejects a source like that when it is indexed, so make it recognisable first, so
            // that reindex copies the document and update by query rewrites it, instead of failing it. Neither fix changes a value.
            if (type == XContentType.YAML) {
                sourceRef = CompositeBytesReference.of(YAML_MARKER, sourceRef);
            } else {
                assert type == XContentType.JSON : type;
                BytesReference withoutComments = withoutComments(sourceRef);
                if (withoutComments != null) {
                    sourceRef = withoutComments;
                }
            }
        }
        this.source = sourceRef;
        this.sourceType = type;
    }

    /**
     * Rewrites JSON that starts with a comment without the comments, or returns {@code null} if the bytes turn out not to be
     * well-formed. Numbers are written as they were read: a JSON parser would turn {@code 1.2300} into {@code 1.23}, and a field
     * mapped as {@code keyword} would then index a different term.
     */
    private static BytesReference withoutComments(BytesReference source) {
        try (
            XContentParser parser = XContentHelper.createParserNotCompressed(XContentParserConfiguration.EMPTY, source, XContentType.JSON);
            XContentBuilder builder = XContentFactory.jsonBuilder()
        ) {
            int depth = 0;
            XContentParser.Token token = parser.nextToken();
            do {
                switch (token) {
                    case START_OBJECT -> {
                        builder.startObject();
                        depth++;
                    }
                    case END_OBJECT -> {
                        builder.endObject();
                        depth--;
                    }
                    case START_ARRAY -> {
                        builder.startArray();
                        depth++;
                    }
                    case END_ARRAY -> {
                        builder.endArray();
                        depth--;
                    }
                    case FIELD_NAME -> builder.field(parser.currentName());
                    case VALUE_STRING -> builder.value(parser.text());
                    case VALUE_NUMBER -> builder.rawValue(parser.text());
                    case VALUE_BOOLEAN -> builder.value(parser.booleanValue());
                    case VALUE_NULL -> builder.nullValue();
                    case VALUE_EMBEDDED_OBJECT -> throw new XContentParseException(
                        parser.getTokenLocation(),
                        "unexpected embedded value in a JSON source"
                    );
                }
                token = depth > 0 ? parser.nextToken() : null;
            } while (token != null);
            return BytesReference.bytes(builder);
        } catch (IOException | XContentParseException e) {
            // The type was found from the first token only, so a later syntax error is still possible. Keep the original bytes
            // and let the write fail for this one document, as it would have without the rewrite.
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
