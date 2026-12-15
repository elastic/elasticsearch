/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.map;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.ann.Evaluator;
import org.elasticsearch.compute.ann.Fixed;
import org.elasticsearch.compute.ann.Position;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.FieldExtract;

import java.util.ArrayList;
import java.util.List;

import static org.elasticsearch.compute.ann.Fixed.Scope.THREAD_LOCAL;

/**
 * {@code flattened} as a {@link MapLike}: every name is a key, except the empty one, and every key is a {@code keyword}.
 */
final class FlattenedMapLike implements MapLike {

    static final FlattenedMapLike INSTANCE = new FlattenedMapLike();

    private FlattenedMapLike() {}

    @Override
    public DataType childType(String path) {
        return path.isEmpty() ? null : DataType.KEYWORD;
    }

    @Override
    public ExpressionEvaluator.Factory childEvaluator(Source source, ExpressionEvaluator.Factory map, String path) {
        return new FlattenedMapLikeEvaluator.Factory(source, map, path, context -> new BytesRef(), context -> new ArrayList<>());
    }

    /**
     * A {@code flattened} field keeps every key by itself. Only a name that {@code FIELD_EXTRACT} takes as a key is one here, so
     * that both are loaded and queried alike, see {@link FieldExtract#validateFieldExtractPath}.
     */
    @Override
    public String keyInIndex(String path) {
        try {
            FieldExtract.validateFieldExtractPath(path);
            return path;
        } catch (IllegalArgumentException e) {
            return null;
        }
    }

    /**
     * A {@code flattened} value is a JSON object with the keys of the field, where a key with dots is one key. A value that is no
     * object holds no key. Each value is read up to the key: JSON that cannot be parsed on the way there is a failure for the
     * row, and what follows the key is not looked at. See {@link FieldExtract#collectTopLevelKey} for what the value of a key
     * is read as.
     * <p>
     * This takes the block and not a single value, because a row can hold several maps. The children of all of them are
     * collected before any is appended, so that a map that cannot be parsed leaves nothing of the row behind.
     */
    @Evaluator(warnExceptions = IllegalArgumentException.class)
    static void process(
        BytesRefBlock.Builder builder,
        @Position int position,
        BytesRefBlock maps,
        @Fixed String path,
        @Fixed(includeInToString = false, scope = THREAD_LOCAL) BytesRef scratch,
        @Fixed(includeInToString = false, scope = THREAD_LOCAL) List<BytesRef> values
    ) {
        values.clear();
        int first = maps.getFirstValueIndex(position);
        int end = first + maps.getValueCount(position);
        for (int i = first; i < end; i++) {
            FieldExtract.collectTopLevelKey(maps.getBytesRef(i, scratch), path, values);
        }
        FieldExtract.appendValues(builder, values);
    }
}
