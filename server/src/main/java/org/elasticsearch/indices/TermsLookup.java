/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.indices;

import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.index.query.TermsQueryBuilder;
import org.elasticsearch.xcontent.ConstructingObjectParser;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentFragment;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

import static org.elasticsearch.xcontent.ConstructingObjectParser.constructorArg;

/**
 * Encapsulates the parameters needed to fetch terms.
 */
public class TermsLookup implements Writeable, ToXContentFragment {

    private final String index;
    private final String id;
    private final String path;
    private String routing;

    public TermsLookup(String index, String id, String path) {
        this(index, id, path, TermsQueryBuilder.NAME);
    }

    /**
     * Creates a lookup for a query other than {@code terms}, such as {@code bitmap_terms}, which reads its input from a document
     * in the same way. The query name is used only in validation messages; it is neither stored nor serialized.
     */
    public TermsLookup(String index, String id, String path, String queryName) {
        if (id == null) {
            throw new IllegalArgumentException("[" + queryName + "] query lookup element requires specifying the id.");
        }
        if (path == null) {
            throw new IllegalArgumentException("[" + queryName + "] query lookup element requires specifying the path.");
        }
        if (index == null) {
            throw new IllegalArgumentException("[" + queryName + "] query lookup element requires specifying the index.");
        }
        this.index = index;
        this.id = id;
        this.path = path;
    }

    /**
     * Read from a stream.
     */
    public TermsLookup(StreamInput in) throws IOException {
        id = in.readString();
        path = in.readString();
        index = in.readString();
        routing = in.readOptionalString();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeString(id);
        out.writeString(path);
        out.writeString(index);
        out.writeOptionalString(routing);
    }

    public String index() {
        return index;
    }

    public String id() {
        return id;
    }

    public String path() {
        return path;
    }

    public String routing() {
        return routing;
    }

    public TermsLookup routing(String routing) {
        this.routing = routing;
        return this;
    }

    private static final ConstructingObjectParser<TermsLookup, Void> PARSER = createParser(TermsQueryBuilder.NAME);

    /**
     * Parsers for queries other than {@code terms}, keyed by query name. There is one per query that supports a lookup, so this
     * stays small.
     */
    private static final Map<String, ConstructingObjectParser<TermsLookup, Void>> PARSERS_BY_QUERY_NAME = new ConcurrentHashMap<>();

    private static ConstructingObjectParser<TermsLookup, Void> createParser(String queryName) {
        ConstructingObjectParser<TermsLookup, Void> parser = new ConstructingObjectParser<>(queryName + "_lookup", args -> {
            String index = (String) args[0];
            String id = (String) args[1];
            String path = (String) args[2];
            return new TermsLookup(index, id, path, queryName);
        });
        parser.declareString(constructorArg(), new ParseField("index"));
        parser.declareString(constructorArg(), new ParseField("id"));
        parser.declareString(constructorArg(), new ParseField("path"));
        parser.declareString(TermsLookup::routing, new ParseField("routing"));
        return parser;
    }

    public static TermsLookup parseTermsLookup(XContentParser parser) throws IOException {
        return PARSER.parse(parser, null);
    }

    /**
     * Parses a lookup for a query other than {@code terms}. The query name appears in parsing and validation messages in place
     * of {@code terms}; it does not change what is parsed or serialized.
     */
    public static TermsLookup parseTermsLookup(XContentParser parser, String queryName) throws IOException {
        if (TermsQueryBuilder.NAME.equals(queryName)) {
            return parseTermsLookup(parser);
        }
        return PARSERS_BY_QUERY_NAME.computeIfAbsent(queryName, TermsLookup::createParser).parse(parser, null);
    }

    @Override
    public String toString() {
        return index + "/" + id + "/" + path;
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        builder.field("index", index);
        builder.field("id", id);
        builder.field("path", path);
        if (routing != null) {
            builder.field("routing", routing);
        }
        return builder;
    }

    @Override
    public int hashCode() {
        return Objects.hash(index, id, path, routing);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        TermsLookup other = (TermsLookup) obj;
        return Objects.equals(index, other.index)
            && Objects.equals(id, other.id)
            && Objects.equals(path, other.path)
            && Objects.equals(routing, other.routing);
    }
}
