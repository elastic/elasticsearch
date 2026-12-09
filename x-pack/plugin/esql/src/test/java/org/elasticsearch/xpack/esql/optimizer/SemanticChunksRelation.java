/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer;

import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.mapper.blockloader.BlockLoaderFunctionConfig;
import org.elasticsearch.index.query.MatchQueryBuilder;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.SemanticChunksEsField;
import org.elasticsearch.xpack.esql.index.IndexProperties;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;

import java.util.List;
import java.util.Map;

/**
 * A hand-built relation with a semantic chunks column, for the rules that must treat that column differently from
 * the field it is named after.
 *
 * @param relation the relation that outputs {@code message}, {@code body} and {@code chunks}
 * @param message  an ordinary keyword field
 * @param body     the field the chunks come from
 * @param chunks   the chunk column as a data node receives it, with its query built: synthetic, so its {@code fieldName()} is
 *                 {@code body}
 */
public record SemanticChunksRelation(EsRelation relation, FieldAttribute message, FieldAttribute body, FieldAttribute chunks) {

    public static SemanticChunksRelation create() {
        FieldAttribute message = new FieldAttribute(Source.EMPTY, null, null, "message", keyword("message"));
        FieldAttribute body = new FieldAttribute(Source.EMPTY, null, null, "body", keyword("body"));
        SemanticChunksEsField chunksField = new SemanticChunksEsField(
            keyword("body"),
            3,
            true,
            null,
            "dragons",
            new MatchQueryBuilder("body", "dragons"),
            Source.EMPTY
        );
        FieldAttribute chunks = new FieldAttribute(Source.EMPTY, null, null, "$$body$chunks", chunksField, true);
        EsRelation relation = new EsRelation(
            Source.EMPTY,
            "test",
            IndexMode.STANDARD,
            Map.of(),
            Map.of(),
            Map.of("test", new IndexProperties(IndexMode.STANDARD, 0)),
            List.<Attribute>of(message, body, chunks)
        );
        return new SemanticChunksRelation(relation, message, body, chunks);
    }

    public BlockLoaderFunctionConfig.SemanticChunks config() {
        return (BlockLoaderFunctionConfig.SemanticChunks) ((SemanticChunksEsField) chunks.field()).functionConfig();
    }

    private static EsField keyword(String name) {
        return new EsField(name, DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
    }
}
