/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.multivalue;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.compute.ann.Evaluator;
import org.elasticsearch.compute.ann.Fixed;
import org.elasticsearch.compute.ann.Position;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.BreakingBytesRefBuilder;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.expression.function.Example;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesTo;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesToLifecycle;
import org.elasticsearch.xpack.esql.expression.function.FunctionDefinition;
import org.elasticsearch.xpack.esql.expression.function.FunctionInfo;
import org.elasticsearch.xpack.esql.expression.function.OptionalArgument;
import org.elasticsearch.xpack.esql.expression.function.Param;
import org.elasticsearch.xpack.esql.expression.function.scalar.EsqlScalarFunction;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.compute.ann.Fixed.Scope.THREAD_LOCAL;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.FIRST;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.SECOND;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.ParamOrdinal.THIRD;
import static org.elasticsearch.xpack.esql.core.expression.TypeResolutions.isString;

/**
 * Combines the values from two multivalued fields with a delimiter that joins them together.
 */
public class MvZip extends EsqlScalarFunction implements OptionalArgument, EvaluatorMapper {
    public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(Expression.class, "MvZip", MvZip::new);
    public static final FunctionDefinition DEFINITION = FunctionDefinition.def(MvZip.class).ternary(MvZip::new).name("mv_zip");

    private final Expression mvLeft, mvRight, delim;
    private static final Literal COMMA = new Literal(Source.EMPTY, BytesRefs.toBytesRef(","), DataType.TEXT);

    @FunctionInfo(
        appliesTo = { @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.GA) },
        returnType = { "keyword" },
        briefSummary = "Combines values from two multi-value fields with a delimiter.",
        description = "Combines the values from two multivalued fields with a delimiter that joins them together.",
        examples = @Example(file = "string", tag = "mv_zip")
    )
    public MvZip(
        Source source,
        @Param(
            name = "string1",
            type = { "keyword", "text" },
            description = "Expression that can be null, a single value, or multiple values."
        ) Expression mvLeft,
        @Param(
            name = "string2",
            type = { "keyword", "text" },
            description = "Expression that can be null, a single value, or multiple values."
        ) Expression mvRight,
        @Param(
            name = "delim",
            type = { "keyword", "text" },
            description = "Delimiter. Optional; if omitted, `,` is used as a default delimiter.",
            optional = true
        ) Expression delim
    ) {
        super(source, delim == null ? Arrays.asList(mvLeft, mvRight, COMMA) : Arrays.asList(mvLeft, mvRight, delim));
        this.mvLeft = mvLeft;
        this.mvRight = mvRight;
        this.delim = delim;
    }

    private MvZip(StreamInput in) throws IOException {
        this(
            Source.readFrom((PlanStreamInput) in),
            in.readNamedWriteable(Expression.class),
            in.readNamedWriteable(Expression.class),
            in.readOptionalNamedWriteable(Expression.class)
        );
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        Source.EMPTY.writeTo(out);
        out.writeNamedWriteable(mvLeft);
        out.writeNamedWriteable(mvRight);
        out.writeOptionalNamedWriteable(delim);
    }

    @Override
    public String getWriteableName() {
        return ENTRY.name;
    }

    @Override
    protected TypeResolution resolveType() {
        if (childrenResolved() == false) {
            return new TypeResolution("Unresolved children");
        }

        TypeResolution resolution = isString(mvLeft, sourceText(), FIRST);
        if (resolution.unresolved()) {
            return resolution;
        }

        resolution = isString(mvRight, sourceText(), SECOND);
        if (resolution.unresolved()) {
            return resolution;
        }

        if (delim != null) {
            resolution = isString(delim, sourceText(), THIRD);
            if (resolution.unresolved()) {
                return resolution;
            }
        }

        return resolution;
    }

    @Override
    public boolean foldable() {
        return mvLeft.foldable() && mvRight.foldable() && (delim == null || delim.foldable());
    }

    @Override
    public Nullability nullable() {
        // Nullability.TRUE means if *any* parameter is null we return null. We're only null if the first two are null.
        return Nullability.FALSE;
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        return new MvZipEvaluator.Factory(
            source(),
            toEvaluator.apply(mvLeft),
            toEvaluator.apply(mvRight),
            toEvaluator.apply(delim == null ? COMMA : delim),
            context -> new BreakingBytesRefBuilder(context.breaker(), "mv_zip")
        );
    }

    @Override
    public Expression replaceChildren(List<Expression> newChildren) {
        return new MvZip(source(), newChildren.get(0), newChildren.get(1), newChildren.size() > 2 ? newChildren.get(2) : null);
    }

    @Override
    protected NodeInfo<? extends Expression> info() {
        return NodeInfo.create(this, MvZip::new, mvLeft, mvRight, delim);
    }

    @Override
    public DataType dataType() {
        return DataType.KEYWORD;
    }

    private static void buildOneSide(BytesRefBlock.Builder builder, int start, int end, BytesRefBlock field, BytesRef fieldScratch) {
        builder.beginPositionEntry();
        for (int i = start; i < end; i++) {
            builder.appendBytesRef(field.getBytesRef(i, fieldScratch));
        }
        builder.endPositionEntry();
    }

    @Evaluator
    static void process(
        BytesRefBlock.Builder builder,
        @Position int position,
        BytesRefBlock leftField,
        BytesRefBlock rightField,
        BytesRef delim,
        @Fixed(includeInToString = false, scope = THREAD_LOCAL) BreakingBytesRefBuilder work
    ) {
        if (leftField.mayHaveNullElements() || rightField.mayHaveNullElements()) {
            processNullElements(builder, position, leftField, rightField, delim, work);
            return;
        }
        int leftFieldValueCount = leftField.getValueCount(position);
        int rightFieldValueCount = rightField.getValueCount(position);

        int leftFirst = leftField.getFirstValueIndex(position);
        int rightFirst = rightField.getFirstValueIndex(position);

        BytesRef fieldScratch = new BytesRef();

        // nulls
        if (leftField.isNull(position)) {
            if (rightFieldValueCount == 1) {
                builder.appendBytesRef(rightField.getBytesRef(rightFirst, fieldScratch));
                return;
            }
            buildOneSide(builder, rightFirst, rightFirst + rightFieldValueCount, rightField, fieldScratch);
            return;
        }

        if (rightField.isNull(position)) {
            if (leftFieldValueCount == 1) {
                builder.appendBytesRef(leftField.getBytesRef(leftFirst, fieldScratch));
                return;
            }
            buildOneSide(builder, leftFirst, leftFirst + leftFieldValueCount, leftField, fieldScratch);
            return;
        }

        // single value
        if (leftFieldValueCount == 1 && rightFieldValueCount == 1) {
            work.clear();
            work.append(leftField.getBytesRef(leftFirst, fieldScratch));
            work.append(delim);
            work.append(rightField.getBytesRef(rightFirst, fieldScratch));
            builder.appendBytesRef(work.bytesRefView());
            return;
        }
        // multiple values
        int leftIndex = 0, rightIndex = 0;
        builder.beginPositionEntry();
        while (leftIndex < leftFieldValueCount && rightIndex < rightFieldValueCount) {
            // concat
            work.clear();
            work.append(leftField.getBytesRef(leftIndex + leftFirst, fieldScratch));
            work.append(delim);
            work.append(rightField.getBytesRef(rightIndex + rightFirst, fieldScratch));
            builder.appendBytesRef(work.bytesRefView());
            leftIndex++;
            rightIndex++;
        }
        while (leftIndex < leftFieldValueCount) {
            work.clear();
            work.append(leftField.getBytesRef(leftIndex + leftFirst, fieldScratch));
            builder.appendBytesRef(work.bytesRefView());
            leftIndex++;
        }
        while (rightIndex < rightFieldValueCount) {
            work.clear();
            work.append(rightField.getBytesRef(rightIndex + rightFirst, fieldScratch));
            builder.appendBytesRef(work.bytesRefView());
            rightIndex++;
        }
        builder.endPositionEntry();
    }

    /**
     * {@link #process} for sides that may hold {@code null} elements. A {@code null} element is zipped like any other
     * element: a pair holding one is a {@code null} element in that position. As today, an element with nothing
     * opposite, because the other side is shorter or is a {@code null} row, is emitted alone.
     */
    private static void processNullElements(
        BytesRefBlock.Builder builder,
        int position,
        BytesRefBlock leftField,
        BytesRefBlock rightField,
        BytesRef delim,
        BreakingBytesRefBuilder work
    ) {
        BytesRef scratch = new BytesRef();
        if (leftField.isNull(position)) {
            builder.copyFrom(rightField, position, scratch);
            return;
        }
        if (rightField.isNull(position)) {
            builder.copyFrom(leftField, position, scratch);
            return;
        }
        int leftCount = leftField.getValueCount(position);
        int rightCount = rightField.getValueCount(position);
        int leftFirst = leftField.getFirstValueIndex(position);
        int rightFirst = rightField.getFirstValueIndex(position);
        int count = Math.max(leftCount, rightCount);
        builder.beginPositionEntry();
        for (int i = 0; i < count; i++) {
            boolean hasLeft = i < leftCount;
            boolean hasRight = i < rightCount;
            if ((hasLeft && leftField.isNullElement(leftFirst + i)) || (hasRight && rightField.isNullElement(rightFirst + i))) {
                builder.appendNullElement();
                continue;
            }
            work.clear();
            if (hasLeft) {
                work.append(leftField.getBytesRef(leftFirst + i, scratch));
            }
            if (hasLeft && hasRight) {
                work.append(delim);
            }
            if (hasRight) {
                work.append(rightField.getBytesRef(rightFirst + i, scratch));
            }
            builder.appendBytesRef(work.bytesRefView());
        }
        builder.endPositionEntry();
    }

    Expression mvLeft() {
        return mvLeft;
    }

    Expression mvRight() {
        return mvRight;
    }

    Expression delim() {
        return delim;
    }
}
