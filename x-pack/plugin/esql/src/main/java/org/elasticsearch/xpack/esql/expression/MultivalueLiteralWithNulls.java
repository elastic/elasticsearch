/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.LeafExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.NodeStringMapper;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * A multivalue written in the query with at least one {@code null} element, such as {@code [1, null, 3]}.
 * <p>
 *     Deliberately not a {@link org.elasticsearch.xpack.esql.core.expression.Literal} and not foldable: a Java list with a
 *     {@code null} member must never reach constant folding, because the code that folds multivalues predates
 *     {@code null} elements. The value only ever exists as a block, built by this expression's evaluator. The verifier
 *     refuses it unless the {@code mv_null_elements} setting is on.
 * </p>
 */
public final class MultivalueLiteralWithNulls extends LeafExpression implements EvaluatorMapper {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
        Expression.class,
        "MultivalueLiteralWithNulls",
        MultivalueLiteralWithNulls::readFrom
    );

    private final List<Object> values;
    private final DataType dataType;

    /**
     * @param values the elements, in order, {@code null} for a {@code null} element; at least one is not {@code null},
     *               which gives the literal its type
     */
    public MultivalueLiteralWithNulls(Source source, List<Object> values, DataType dataType) {
        super(source);
        assert values.stream().anyMatch(Objects::isNull) : "use Literal for a multivalue without null elements";
        assert values.stream().anyMatch(Objects::nonNull) : "a multivalue of only null elements has no type";
        this.values = new ArrayList<>(values);
        this.dataType = dataType;
    }

    private static MultivalueLiteralWithNulls readFrom(StreamInput in) throws IOException {
        Source source = Source.readFrom((PlanStreamInput) in);
        List<Object> values = in.readCollectionAsList(StreamInput::readGenericValue);
        DataType dataType = DataType.readFrom(in);
        return new MultivalueLiteralWithNulls(source, values, dataType);
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        source().writeTo(out);
        out.writeCollection(values, StreamOutput::writeGenericValue);
        dataType.writeTo(out);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    protected NodeInfo<MultivalueLiteralWithNulls> info() {
        return NodeInfo.create(this, MultivalueLiteralWithNulls::new, values, dataType);
    }

    public List<Object> values() {
        return Collections.unmodifiableList(values);
    }

    @Override
    public boolean foldable() {
        return false;
    }

    /** Places that need a constant, such as {@code LIMIT}, fold their argument; this one is not a constant. */
    @Override
    public Object fold(FoldContext ctx) {
        throw new InvalidArgumentException("a multivalue with null elements [{}] is not a constant", this);
    }

    /** Never null, because at least one element is a value: a literal of only null elements is rejected at parsing. */
    @Override
    public Nullability nullable() {
        return Nullability.FALSE;
    }

    @Override
    public DataType dataType() {
        return dataType;
    }

    @Override
    public boolean resolved() {
        return true;
    }

    /** One position per row of {@code positions}, each holding this multivalue. */
    public Block block(BlockFactory blockFactory, int positions) {
        ElementType elementType = PlannerUtils.toElementType(dataType);
        try (Block.Builder builder = elementType.newBlockBuilder(positions, blockFactory)) {
            for (int p = 0; p < positions; p++) {
                builder.beginPositionEntry();
                for (Object value : values) {
                    if (value == null) {
                        builder.appendNullElement();
                    } else {
                        BlockUtils.appendValue(builder, value, elementType);
                    }
                }
                builder.endPositionEntry();
            }
            return builder.build();
        }
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        return new Factory(this);
    }

    private record Factory(MultivalueLiteralWithNulls literal) implements ExpressionEvaluator.Factory {
        @Override
        public ExpressionEvaluator get(DriverContext context) {
            return new Evaluator(context.blockFactory(), literal);
        }

        @Override
        public boolean eagerEvalSafeInLazy() {
            return true;
        }

        @Override
        public String toString() {
            return "MultivalueLiteralWithNulls[" + literal + "]";
        }
    }

    private record Evaluator(BlockFactory blockFactory, MultivalueLiteralWithNulls literal) implements ExpressionEvaluator {
        private static final long BASE_RAM_BYTES_USED = RamUsageEstimator.shallowSizeOfInstance(Evaluator.class);

        @Override
        public Block eval(Page page) {
            return literal.block(blockFactory, page.getPositionCount());
        }

        @Override
        public long baseRamBytesUsed() {
            return BASE_RAM_BYTES_USED;
        }

        @Override
        public void close() {}

        @Override
        public String toString() {
            return "MultivalueLiteralWithNulls[" + literal + "]";
        }
    }

    @Override
    public int hashCode() {
        return Objects.hash(values, dataType);
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        MultivalueLiteralWithNulls other = (MultivalueLiteralWithNulls) obj;
        return Objects.equals(values, other.values) && dataType == other.dataType;
    }

    @Override
    public String toString() {
        return render(NodeStringMapper.IDENTITY);
    }

    @Override
    public void nodeString(StringBuilder sb, NodeStringFormat format, NodeStringMapper mapper) {
        // Like Literal: each value goes through the mapper, raw under IDENTITY, an interned token under anonymization.
        sb.append(render(mapper)).append('[').append(dataType).append(']');
    }

    private String render(NodeStringMapper mapper) {
        return values.stream().map(v -> v == null ? "null" : mapper.literal(v, dataType)).collect(Collectors.joining(", ", "[", "]"));
    }
}
