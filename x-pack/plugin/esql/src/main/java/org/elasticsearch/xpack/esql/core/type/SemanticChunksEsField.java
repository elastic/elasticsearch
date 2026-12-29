/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.type;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig.SemanticChunks;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig.SemanticChunks.HighlightTags;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;

import java.io.IOException;
import java.util.Map;
import java.util.Objects;

/**
 * The column that loads the best-matching stored chunks of a {@code semantic_text} field, as keywords.
 * Unlike other {@link FunctionEsField}s it is serialized, because the analyzer creates it on the coordinator and the
 * data nodes need its parameters and, once resolved, the {@link QueryBuilder} that carries the query embedding. The query
 * text is only written while the builder is unresolved, since only building the builder reads it.
 * <p>
 * Equality comes from the {@link SemanticChunks} config, so the query builder is compared by identity. The
 * {@code with...} methods preserve the builder unless {@link #withQueryBuilder} replaces it. The plan serializer caches
 * field instances: repeated writes of the same field reuse its cache entry, but distinct fields can serialize the same
 * builder again.
 * <p>
 * It also carries the {@link Source} of the call that created it. {@code FieldAttribute} serializes {@link Source#EMPTY},
 * so data nodes need it here to locate the loader's warnings. Like plan nodes, the source does not take part in equality.
 */
public class SemanticChunksEsField extends FunctionEsField {
    public static final TransportVersion ESQL_SEMANTIC_CHUNKS_COLUMN = TransportVersion.fromName("esql_semantic_chunks_column");

    private final Source source;

    public SemanticChunksEsField(
        EsField esField,
        int numChunks,
        boolean scoreOrder,
        @Nullable HighlightTags tags,
        @Nullable String queryText,
        @Nullable QueryBuilder queryBuilder,
        Source source
    ) {
        super(esField, DataType.KEYWORD, new SemanticChunks(numChunks, scoreOrder, tags, queryText, queryBuilder, null));
        this.source = Objects.requireNonNull(source, "source");
    }

    public static SemanticChunksEsField readField(StreamInput in) throws IOException {
        EsField field = new EsField(in);
        int numChunks = in.readVInt();
        boolean scoreOrder = in.readBoolean();
        HighlightTags tags = in.readOptional(SemanticChunksEsField::readTags);
        QueryBuilder queryBuilder = in.readOptionalNamedWriteable(QueryBuilder.class);
        String queryText = queryBuilder == null ? in.readString() : null;
        Source source = Source.readFrom((PlanStreamInput) in);
        return new SemanticChunksEsField(field, numChunks, scoreOrder, tags, queryText, queryBuilder, source);
    }

    /**
     * {@link FunctionEsField#writeTo} throws, so this repeats the body of {@link EsField#writeTo}.
     */
    @Override
    public void writeTo(StreamOutput out) throws IOException {
        if (out.getTransportVersion().supports(ESQL_SEMANTIC_CHUNKS_COLUMN) == false) {
            throw new IllegalStateException(
                "transport version [" + out.getTransportVersion() + "] does not support [" + ESQL_SEMANTIC_CHUNKS_COLUMN + "]"
            );
        }
        if (((PlanStreamOutput) out).writeEsFieldCacheHeader(this, out.getTransportVersion())) {
            writeContent(out);
        }
    }

    @Override
    public void writeContent(StreamOutput out) throws IOException {
        super.writeContent(out);
        out.writeVInt(numChunks());
        out.writeBoolean(scoreOrder());
        out.writeOptional(SemanticChunksEsField::writeTags, tags());
        QueryBuilder queryBuilder = queryBuilder();
        out.writeOptionalNamedWriteable(queryBuilder);
        if (queryBuilder == null) {
            out.writeString(queryText());
        }
        source.writeTo(out);
    }

    private static HighlightTags readTags(StreamInput in) throws IOException {
        return new HighlightTags(in.readString(), in.readString(), in.readBoolean());
    }

    private static void writeTags(StreamOutput out, HighlightTags tags) throws IOException {
        out.writeString(tags.preTag());
        out.writeString(tags.postTag());
        out.writeBoolean(tags.html());
    }

    @Override
    public String getWriteableName(TransportVersion transportVersion) {
        return "SemanticChunksEsField";
    }

    public int numChunks() {
        return semanticChunks().numChunks();
    }

    public boolean scoreOrder() {
        return semanticChunks().scoreOrder();
    }

    /** The tags that wrap each chunk, or {@code null} when the call does not highlight. */
    @Nullable
    public HighlightTags tags() {
        return semanticChunks().tags();
    }

    /** The query text, or {@code null} on a copy read after the builder was resolved. */
    @Nullable
    public String queryText() {
        return semanticChunks().queryText();
    }

    @Nullable
    public QueryBuilder queryBuilder() {
        return semanticChunks().queryBuilder();
    }

    public Source source() {
        return source;
    }

    /**
     * A {@code null} builder is only valid while the field still has its query text: a copy read from the wire after
     * resolution has no text, so clearing its builder throws {@link IllegalArgumentException}.
     */
    public SemanticChunksEsField withQueryBuilder(@Nullable QueryBuilder newQueryBuilder) {
        return new SemanticChunksEsField(this, numChunks(), scoreOrder(), tags(), queryText(), newQueryBuilder, source);
    }

    @Override
    public EsField withProperties(Map<String, EsField> newProperties) {
        EsField plain = new EsField(getName(), getDataType(), newProperties, isAggregatable(), isAlias(), getTimeSeriesFieldType());
        return new SemanticChunksEsField(plain, numChunks(), scoreOrder(), tags(), queryText(), queryBuilder(), source);
    }

    /** The column is always {@link DataType#KEYWORD}. */
    @Override
    public EsField withDataType(DataType esDataType) {
        return this;
    }

    /**
     * Leaves out the query text, the builder's content, the tags and the call source: they come from the user's query, and a
     * field's description can end up in logs and error messages. The builder's name shows whether the query was resolved.
     */
    @Override
    public String toString() {
        return Strings.format(
            "%s (numChunks=%s, order=%s, highlight=%s, builder=%s)",
            super.toString(),
            numChunks(),
            scoreOrder() ? "score" : "none",
            tags() != null,
            queryBuilder() == null ? "unresolved" : queryBuilder().getName()
        );
    }

    private SemanticChunks semanticChunks() {
        return (SemanticChunks) functionConfig();
    }
}
