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
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig.SemanticChunks;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;

import java.io.IOException;
import java.util.Map;

/**
 * The column {@code TOP_SEMANTIC_CHUNKS} loads: the best-matching chunks of a {@code semantic_text} field, as keywords.
 * Unlike other {@link FunctionEsField}s it is serialized, because the analyzer creates it on the coordinator and the
 * data nodes need its parameters and, once resolved, the {@link QueryBuilder} that carries the query embedding.
 * <p>
 * Equality comes from the {@link SemanticChunks} config, so the query builder is compared by identity. All
 * {@code with...} methods keep the same builder instance, because the plan serializer caches fields by identity and
 * so writes the builder once per plan.
 * <p>
 * It also carries the {@link Source} of the {@code TOP_SEMANTIC_CHUNKS} call, because {@code FieldAttribute} serializes
 * {@link Source#EMPTY} and data nodes need the call's location for the loader's warnings. Like plan nodes, the source
 * does not take part in equality.
 */
public class SemanticChunksEsField extends FunctionEsField {
    public static final TransportVersion ESQL_TOP_SEMANTIC_CHUNKS = TransportVersion.fromName("esql_top_semantic_chunks");
    public static final TransportVersion ESQL_TOP_SEMANTIC_CHUNKS_WARNING_SOURCE = TransportVersion.fromName(
        "esql_top_semantic_chunks_warning_source"
    );

    private final Source source;

    public SemanticChunksEsField(
        EsField esField,
        int numChunks,
        boolean scoreOrder,
        int numWords,
        String queryText,
        @Nullable QueryBuilder queryBuilder,
        Source source
    ) {
        super(
            esField,
            DataType.KEYWORD,
            new SemanticChunks(esField.getName(), numChunks, scoreOrder, numWords, queryText, queryBuilder, null)
        );
        this.source = source;
    }

    public static SemanticChunksEsField readField(StreamInput in) throws IOException {
        EsField field = new EsField(in);
        return new SemanticChunksEsField(
            field,
            in.readVInt(),
            in.readBoolean(),
            in.readVInt(),
            in.readString(),
            in.readOptionalNamedWriteable(QueryBuilder.class),
            // Peers older than the source stay without it, so their warnings have no location.
            in.getTransportVersion().supports(ESQL_TOP_SEMANTIC_CHUNKS_WARNING_SOURCE)
                ? Source.readFrom((PlanStreamInput) in)
                : Source.EMPTY
        );
    }

    /**
     * {@link FunctionEsField#writeTo} throws, so this repeats the body of {@link EsField#writeTo}.
     */
    @Override
    public void writeTo(StreamOutput out) throws IOException {
        if (out.getTransportVersion().supports(ESQL_TOP_SEMANTIC_CHUNKS) == false) {
            throw new IllegalStateException(
                "transport version [" + out.getTransportVersion() + "] does not support [" + ESQL_TOP_SEMANTIC_CHUNKS + "]"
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
        out.writeVInt(numWords());
        out.writeString(queryText());
        out.writeOptionalNamedWriteable(queryBuilder());
        if (out.getTransportVersion().supports(ESQL_TOP_SEMANTIC_CHUNKS_WARNING_SOURCE)) {
            source.writeTo(out);
        }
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

    public int numWords() {
        return semanticChunks().numWords();
    }

    public String queryText() {
        return semanticChunks().queryText();
    }

    @Nullable
    public QueryBuilder queryBuilder() {
        return semanticChunks().queryBuilder();
    }

    /** The {@code TOP_SEMANTIC_CHUNKS} call, or {@link Source#EMPTY} when read from an older peer. */
    public Source source() {
        return source;
    }

    public SemanticChunksEsField withQueryBuilder(@Nullable QueryBuilder newQueryBuilder) {
        return new SemanticChunksEsField(this, numChunks(), scoreOrder(), numWords(), queryText(), newQueryBuilder, source);
    }

    @Override
    public EsField withProperties(Map<String, EsField> newProperties) {
        EsField source = new EsField(getName(), getDataType(), newProperties, isAggregatable(), isAlias(), getTimeSeriesFieldType());
        return new SemanticChunksEsField(source, numChunks(), scoreOrder(), numWords(), queryText(), queryBuilder(), this.source);
    }

    /** The column is always {@link DataType#KEYWORD}. */
    @Override
    public EsField withDataType(DataType esDataType) {
        return this;
    }

    private SemanticChunks semanticChunks() {
        return (SemanticChunks) functionConfig();
    }
}
