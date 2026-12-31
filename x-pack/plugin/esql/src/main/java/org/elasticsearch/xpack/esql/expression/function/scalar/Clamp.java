/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.AnyNullIsNull;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.TypeResolutions;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.OnlySurrogateExpression;
import org.elasticsearch.xpack.esql.expression.function.Example;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesTo;
import org.elasticsearch.xpack.esql.expression.function.FunctionAppliesToLifecycle;
import org.elasticsearch.xpack.esql.expression.function.FunctionDefinition;
import org.elasticsearch.xpack.esql.expression.function.FunctionInfo;
import org.elasticsearch.xpack.esql.expression.function.Param;
import org.elasticsearch.xpack.esql.expression.function.Signature;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.Case;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.ClampMax;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.ClampMin;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDouble;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.promql.function.PromqlFunctionDefinition;

import java.io.IOException;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

import static org.elasticsearch.xpack.esql.core.type.DataType.NULL;

/**
 * Clamps the values of all samples to have a lower limit of min and an upper limit of max.
 */
public class Clamp extends EsqlScalarFunction implements OnlySurrogateExpression, AnyNullIsNull {
    private final Expression field;
    private final Expression min;
    private final Expression max;
    private DataType resolvedType;

    public static final FunctionDefinition DEFINITION = FunctionDefinition.def(Clamp.class).ternary(Clamp::new).name("clamp");
    public static final PromqlFunctionDefinition PROMQL_DEFINITION = PromqlFunctionDefinition.def()
        // Prometheus clamp returns an empty result (drops the series) when max < min, whereas ES|QL clamp would return
        // the bound. Emit NULL in that case so applyNullOutputFilter drops the row, matching Prometheus.
        .ternaryValueTransformation(
            PromqlFunctionDefinition.MIN_SCALAR,
            PromqlFunctionDefinition.MAX_SCALAR,
            (source, field, min, max) -> new Case(
                source,
                new LessThan(source, max, min),
                List.of(new Literal(source, null, NULL), new Clamp(source, promqlField(source, field), min, max))
            )
        )
        .description("Clamps the sample values of all elements to be within [min, max].")
        .example("clamp(http_requests_total, 0, 100)")
        .stack(PromqlFunctionDefinition.STACK_PREVIEW_9_4_GA_9_5)
        .name("clamp");

    /**
     * The field of a PromQL {@code clamp}, {@code clamp_min} or {@code clamp_max}. A metric no index maps is a field without a
     * type, which the clamp functions reject; in PromQL it is a series without samples. Such a field is still unresolved when
     * the command is translated and becomes {@code null} after, so it is read as a double, which a null makes a double
     * without a value: the clamp gives no element, as Prometheus answers. A mapped field is left as it is.
     */
    public static Expression promqlField(Source source, Expression field) {
        return field.resolved() == false || field.dataType() == NULL ? ToDouble.implicit(source, field) : field;
    }

    @FunctionInfo(
        returnType = {
            "double",
            "integer",
            "long",
            "double",
            "unsigned_long",
            "keyword",
            "ip",
            "boolean",
            "date",
            "date_nanos",
            "version" },
        signatures = {
            @Signature(params = { "boolean", "boolean", "boolean" }, returnType = "boolean"),
            @Signature(params = { "date", "date", "date" }, returnType = "date"),
            @Signature(params = { "date_nanos", "date_nanos", "date_nanos" }, returnType = "date_nanos"),
            @Signature(params = { "integer", "integer", "integer" }, returnType = "integer"),
            @Signature(params = { "long", "integer|long", "integer|long" }, returnType = "long"),
            @Signature(params = { "integer", "long", "integer|long" }, returnType = "long"),
            @Signature(params = { "integer", "integer", "long" }, returnType = "long"),
            @Signature(params = { "double", "integer|long|double", "integer|long|double" }, returnType = "double"),
            @Signature(params = { "integer|long", "double", "integer|long|double" }, returnType = "double"),
            @Signature(params = { "integer|long", "integer|long", "double" }, returnType = "double"),
            @Signature(params = { "double", "unsigned_long", "unsigned_long" }, returnType = "double"),
            @Signature(params = { "integer", "unsigned_long", "unsigned_long" }, returnType = "unsigned_long"),
            @Signature(params = { "ip", "ip", "ip" }, returnType = "ip"),
            @Signature(params = { "STRING", "STRING", "STRING" }, returnType = "keyword"),
            @Signature(params = { "long", "unsigned_long", "unsigned_long" }, returnType = "unsigned_long"),
            @Signature(params = { "unsigned_long", "double", "double" }, returnType = "double"),
            @Signature(params = { "unsigned_long", "integer", "integer" }, returnType = "unsigned_long"),
            @Signature(params = { "unsigned_long", "long", "long" }, returnType = "long"),
            @Signature(params = { "unsigned_long", "unsigned_long", "unsigned_long" }, returnType = "unsigned_long"),
            @Signature(params = { "version", "version", "version" }, returnType = "version") },
        briefSummary = "Clamps values to a specified minimum and maximum range.",
        description = "Limits (or clamps) the values of all samples to have a lower limit of min and an upper limit of max.",
        examples = { @Example(file = "k8s-timeseries-clamp", tag = "clamp") },
        preview = true,
        appliesTo = { @FunctionAppliesTo(lifeCycle = FunctionAppliesToLifecycle.PREVIEW, version = "9.3.0") }
    )
    public Clamp(
        Source source,
        @Param(
            name = "field",
            type = {
                "double",
                "integer",
                "long",
                "double",
                "unsigned_long",
                "keyword",
                "text",
                "ip",
                "boolean",
                "date",
                "date_nanos",
                "version" },
            description = "Expression to clamp. If `null`, the function returns `null`."
        ) Expression field,
        @Param(
            name = "min",
            type = {
                "double",
                "integer",
                "long",
                "double",
                "unsigned_long",
                "keyword",
                "text",
                "ip",
                "boolean",
                "date",
                "date_nanos",
                "version" },
            description = "The min value to clamp data into."
        ) Expression min,
        @Param(
            name = "max",
            type = {
                "double",
                "integer",
                "long",
                "double",
                "unsigned_long",
                "keyword",
                "text",
                "ip",
                "boolean",
                "date",
                "date_nanos",
                "version" },
            description = "The max value to clamp data into."
        ) Expression max
    ) {
        super(source, List.of(field, min, max));
        this.field = field;
        this.min = min;
        this.max = max;
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("Clamp does not support serialization.");
    }

    @Override
    protected TypeResolution resolveType() {
        if (childrenResolved() == false) {
            return new TypeResolution("Unresolved children");
        }

        var field = children().get(0);
        var max = children().get(1);
        var min = children().get(2);
        var fieldDataType = field.dataType().noText();
        TypeResolution resolution = TypeResolutions.isType(
            field,
            t -> t.isNumeric() || t == DataType.BOOLEAN || t.isDate() || DataType.isString(t) || t == DataType.IP || t == DataType.VERSION,
            sourceText(),
            TypeResolutions.ParamOrdinal.FIRST,
            "boolean",
            "date",
            "date_nanos",
            "ip",
            "numeric",
            "string",
            "version"
        );
        if (resolution.unresolved()) {
            return resolution;
        }
        if (fieldDataType == NULL) {
            return new TypeResolution("'field' must not be null in clamp()");
        }
        String boundType = fieldDataType.isNumeric() ? "numeric" : DataType.isString(fieldDataType) ? "string" : fieldDataType.typeName();
        resolution = TypeResolutions.isType(
            max,
            t -> t.isNumeric() ? fieldDataType.isNumeric() : t.noText() == fieldDataType.noText(),
            sourceText(),
            TypeResolutions.ParamOrdinal.SECOND,
            boundType
        );
        if (resolution.unresolved()) {
            return resolution;
        }
        resolution = TypeResolutions.isType(
            min,
            t -> t.isNumeric() ? fieldDataType.isNumeric() : t.noText() == fieldDataType.noText(),
            sourceText(),
            TypeResolutions.ParamOrdinal.THIRD,
            boundType
        );
        if (resolution.unresolved()) {
            return resolution;
        }
        if (fieldDataType.isNumeric() == false) {
            resolvedType = fieldDataType;
        } else {
            // When the types are equally wide, prefer rational numbers
            resolvedType = Stream.of(fieldDataType, max.dataType(), min.dataType())
                .sorted(Comparator.comparingInt(DataType::estimatedSize).thenComparing(DataType::isRationalNumber))
                .toList()
                .getLast();
        }
        return TypeResolution.TYPE_RESOLVED;
    }

    @Override
    public DataType dataType() {
        DataType cached = resolvedType;
        return cached != null ? cached : resolveDataType();
    }

    /**
     * {@link #resolveType} assigns {@link #resolvedType}. Reading it after this thread assigned it can't see {@code null}.
     */
    private DataType resolveDataType() {
        if (resolveType().resolved() == false) {
            throw new EsqlIllegalArgumentException("Unable to resolve data type for clamp_max");
        }
        return resolvedType;
    }

    @Override
    public Expression replaceChildren(List<Expression> newChildren) {
        return new Clamp(source(), newChildren.get(0), newChildren.get(1), newChildren.get(2));
    }

    @Override
    protected NodeInfo<? extends Expression> info() {
        return NodeInfo.create(this, Clamp::new, field, children().get(1), children().get(2));
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        throw new UnsupportedOperationException("Clamp does not support serialization.");
    }

    @Override
    public ExpressionEvaluator.Factory toEvaluator(ToEvaluator toEvaluator) {
        throw new UnsupportedOperationException(
            "Clamp should have been replaced by ClampMin and ClampMax. Something went wrong in the compute engine."
        );
    }

    @Override
    public Expression surrogate() {
        return new ClampMax(source(), new ClampMin(source(), field, min), max);
    }
}
