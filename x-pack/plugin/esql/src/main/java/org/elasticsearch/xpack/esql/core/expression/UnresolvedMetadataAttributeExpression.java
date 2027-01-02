/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.expression;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.tree.Source;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

public class UnresolvedMetadataAttributeExpression extends UnresolvedNamedExpression {

    private final String pattern;

    public UnresolvedMetadataAttributeExpression(Source source, String pattern) {
        super(source, List.of());
        this.pattern = pattern;
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        throw new UnsupportedOperationException("doesn't escape the node");
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("doesn't escape the node");
    }

    @Override
    public Expression replaceChildren(List<Expression> newChildren) {
        return null;
    }

    @Override
    protected NodeInfo<? extends Expression> info() {
        return NodeInfo.create(this, UnresolvedMetadataAttributeExpression::new, pattern);
    }

    @Override
    public Attribute toAttribute() {
        throw new UnsupportedOperationException("not supported");
    }

    public String pattern() {
        return pattern;
    }

    @Override
    protected int innerHashCode(boolean ignoreIds) {
        return Objects.hash(super.innerHashCode(ignoreIds), pattern);
    }

    @Override
    protected boolean innerEquals(Object o, boolean ignoreIds) {
        var other = (UnresolvedMetadataAttributeExpression) o;
        return super.innerEquals(other, true) && pattern.equals(other.pattern);
    }

    @Override
    public Nullability nullable() {
        return Nullability.TRUE;
    }

    @Override
    public String unresolvedMessage() {
        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            if (c == '\\') {
                i++;
            } else if (c == '*' || c == '?') {
                return "Unresolved metadata pattern [" + pattern + "]";
            }
        }
        return "Unknown metadata field [" + pattern + "]";
    }

    /**
     * Prints the name as written: {@link #name()} throws on an unresolved expression, and the parser hands every {@code METADATA}
     * name over as one, so the default would break printing a parsed plan, as text or as JSON.
     */
    @Override
    public void nodeString(StringBuilder sb, NodeStringFormat format, NodeStringMapper mapper) {
        sb.append(mapper.column(pattern));
    }

    @Override
    public String toString() {
        return UNRESOLVED_PREFIX + pattern;
    }
}
