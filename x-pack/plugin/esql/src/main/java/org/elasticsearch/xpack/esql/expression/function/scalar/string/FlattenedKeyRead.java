/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.string;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.MapValueRead;

import java.io.IOException;
import java.util.List;

/**
 * A {@link MapValueRead} of a key from a {@code flattened} field of an index, as the data node that holds the index plans it.
 * <p>
 * It is a {@link FieldExtract}, so that everything a data node does for a {@code FIELD_EXTRACT} with a constant key applies to
 * it: the key is read from the index without the rest of the field, and a comparison with it is pushed to Lucene. Where neither
 * applies it is evaluated as the {@link MapValueRead} it stands for, so a key that a document lacks is {@code null} without a
 * warning either way, unlike in a {@code FIELD_EXTRACT} that a query wrote.
 * <p>
 * Only a data node makes one, from a {@link MapValueRead} that it received, and it has no form of its own on the wire: it is
 * written as that {@link MapValueRead}. {@link #lower} makes it with a literal as the key, which it has to stay.
 */
public final class FlattenedKeyRead extends FieldExtract {

    /**
     * Use {@link #lower}, which only makes one where a key can be read from the index. This is public for tests, among them the
     * test of all node classes, which makes every node through a public constructor.
     */
    public FlattenedKeyRead(Source source, Expression field, Expression key) {
        super(source, field, key);
    }

    /**
     * The form of {@code read} that the node which holds the index plans, or {@code read} itself where it does not read a key
     * from a {@code flattened} field of an index.
     */
    public static Expression lower(MapValueRead read) {
        if (read.map() instanceof FieldAttribute field && field.dataType() == DataType.FLATTENED && isKey(read.path())) {
            return new FlattenedKeyRead(read.source(), field, Literal.keyword(read.source(), read.path()));
        }
        return read;
    }

    /**
     * Whether {@code path} is a name that {@link FieldExtract} takes as a key, see {@link #validateFieldExtractPath}.
     */
    private static boolean isKey(String path) {
        try {
            validateFieldExtractPath(path);
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private MapValueRead read() {
        return new MapValueRead(source(), field(), BytesRefs.toString(((Literal) path()).value()));
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        return read().toEvaluator(toEvaluator);
    }

    @Override
    public String getWriteableName() {
        return MapValueRead.ENTRY.name;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        read().writeTo(out);
    }

    @Override
    public Expression replaceChildren(List<Expression> newChildren) {
        return new FlattenedKeyRead(source(), newChildren.get(0), newChildren.get(1));
    }

    @Override
    protected NodeInfo<? extends Expression> info() {
        return NodeInfo.create(this, FlattenedKeyRead::new, field(), path());
    }
}
