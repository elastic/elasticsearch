/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.gen.argument;

import com.squareup.javapoet.MethodSpec;
import com.squareup.javapoet.TypeName;
import com.squareup.javapoet.TypeSpec;

import java.util.List;
import java.util.function.Consumer;

import javax.lang.model.element.Modifier;

import static org.elasticsearch.compute.gen.Methods.getMethod;
import static org.elasticsearch.compute.gen.Types.BOOLEAN_BLOCK;
import static org.elasticsearch.compute.gen.Types.BYTES_REF_BLOCK;
import static org.elasticsearch.compute.gen.Types.DOUBLE_BLOCK;
import static org.elasticsearch.compute.gen.Types.DOUBLE_RANGE_BLOCK;
import static org.elasticsearch.compute.gen.Types.EXPONENTIAL_HISTOGRAM_BLOCK;
import static org.elasticsearch.compute.gen.Types.EXPRESSION_EVALUATOR;
import static org.elasticsearch.compute.gen.Types.EXPRESSION_EVALUATOR_FACTORY;
import static org.elasticsearch.compute.gen.Types.FLOAT_BLOCK;
import static org.elasticsearch.compute.gen.Types.INT_BLOCK;
import static org.elasticsearch.compute.gen.Types.LONG_BLOCK;
import static org.elasticsearch.compute.gen.Types.LONG_RANGE_BLOCK;
import static org.elasticsearch.compute.gen.Types.TDIGEST_BLOCK;
import static org.elasticsearch.compute.gen.Types.blockType;
import static org.elasticsearch.compute.gen.Types.vectorType;

public record StandardArgument(TypeName type, String name) implements Argument {
    @Override
    public TypeName dataType(boolean blockStyle) {
        if (blockStyle) {
            return isBlockType() ? type : blockType(type);
        }
        return vectorType(type);
    }

    @Override
    public boolean supportsVectorReadAccess() {
        return dataType(false) != null;
    }

    @Override
    public String paramName(boolean blockStyle) {
        return name + (blockStyle ? "Block" : "Vector");
    }

    @Override
    public void declareField(TypeSpec.Builder builder) {
        builder.addField(EXPRESSION_EVALUATOR, name, Modifier.PRIVATE, Modifier.FINAL);
    }

    @Override
    public void declareFactoryField(TypeSpec.Builder builder) {
        builder.addField(EXPRESSION_EVALUATOR_FACTORY, name, Modifier.PRIVATE, Modifier.FINAL);
    }

    @Override
    public void implementCtor(MethodSpec.Builder builder) {
        builder.addParameter(EXPRESSION_EVALUATOR, name);
        builder.addStatement("this.$L = $L", name, name);
    }

    @Override
    public void implementFactoryCtor(MethodSpec.Builder builder) {
        builder.addParameter(EXPRESSION_EVALUATOR_FACTORY, name);
        builder.addStatement("this.$L = $L", name, name);
    }

    @Override
    public String factoryInvocation(MethodSpec.Builder factoryMethodBuilder) {
        return name + ".get(context)";
    }

    @Override
    public void evalToBlock(MethodSpec.Builder builder) {
        TypeName blockType = isBlockType() ? type : blockType(type);
        builder.beginControlFlow("try ($T $LBlock = ($T) $L.eval(page))", blockType, name, blockType, name);
    }

    @Override
    public void closeEvalToBlock(MethodSpec.Builder builder) {
        builder.endControlFlow();
    }

    @Override
    public void resolveVectors(MethodSpec.Builder builder, Consumer<MethodSpec.Builder> onBlock, Consumer<MethodSpec.Builder> onAllNull) {
        builder.addStatement("$T $LVector = $LBlock.asVector()", vectorType(type), name, name);
        builder.beginControlFlow("if ($LVector == null)", name);

        if (onAllNull != null) {
            builder.beginControlFlow("if ($LBlock.areAllValuesNull())", name);
            onAllNull.accept(builder);
            builder.endControlFlow();
        }

        onBlock.accept(builder);

        builder.endControlFlow();
    }

    @Override
    public void createScratch(MethodSpec.Builder builder) {
        if (scratchType() != null) {
            builder.addStatement("$T $LScratch = new $T()", scratchType(), name, scratchType());
        }
    }

    @Override
    public void skipNull(MethodSpec.Builder builder) {
        skipNull(builder, paramName(true));
    }

    @Override
    public void allBlocksAreNull(MethodSpec.Builder builder) {
        skipNull(builder);
    }

    private boolean isBlockType() {
        return isBlockType(type);
    }

    static boolean isBlockType(TypeName type) {
        return type.equals(INT_BLOCK)
            || type.equals(LONG_BLOCK)
            || type.equals(DOUBLE_BLOCK)
            || type.equals(FLOAT_BLOCK)
            || type.equals(BOOLEAN_BLOCK)
            || type.equals(BYTES_REF_BLOCK)
            || type.equals(EXPONENTIAL_HISTOGRAM_BLOCK)
            || type.equals(TDIGEST_BLOCK)
            || type.equals(LONG_RANGE_BLOCK)
            || type.equals(DOUBLE_RANGE_BLOCK);
    }

    @Override
    public void read(MethodSpec.Builder builder, boolean blockStyle) {
        String params = blockStyle ? paramName(true) + ".getFirstValueIndex(p)" : "p";
        if (scratchType() != null) {
            params += ", " + scratchName();
        }
        builder.addStatement("$T $L = $L.$L($L)", type, name, paramName(blockStyle), getMethod(type), params);
    }

    @Override
    public void buildInvocation(StringBuilder pattern, List<Object> args, boolean blockStyle) {
        pattern.append("$L");
        args.add(name);
    }

    @Override
    public void buildToStringInvocation(StringBuilder pattern, List<Object> args, String prefix) {
        pattern.append(" + $S + $L");
        args.add(prefix + name + "=");
        args.add(name);
    }

    @Override
    public String closeInvocation() {
        return name;
    }

    @Override
    public void sumBaseRamBytesUsed(MethodSpec.Builder builder) {
        builder.addStatement("baseRamBytesUsed += $L.baseRamBytesUsed()", name);
    }

    private String nullElementsName() {
        return name + "NullElements";
    }

    @Override
    public void declareNullElements(MethodSpec.Builder builder) {
        builder.addStatement("boolean $L = $L.mayHaveNullElements()", nullElementsName(), blockName());
    }

    /**
     * Skips the position when it holds no value, as an aggregation skips {@code null}: no slots, or only {@code null}
     * elements, so {@code [null]} is not counted as seen.
     */
    @Override
    public void addContinueIfPositionHasNoValueBlock(MethodSpec.Builder builder) {
        builder.addStatement("int $LValueCount = $L.getValueCount(p)", name(), blockName());
        builder.beginControlFlow(
            "if ($LValueCount == 0 || ($L && $L.nullElementCount(p) == $LValueCount))",
            name(),
            nullElementsName(),
            blockName(),
            name()
        );
        builder.addStatement("continue");
        builder.endControlFlow();
    }

    @Override
    public void startBlockProcessingLoop(MethodSpec.Builder builder) {
        builder.addStatement("int $L = $L.getFirstValueIndex(p)", startName(), blockName());
        builder.addStatement("int $L = $L + $LValueCount", endName(), startName(), name());
        builder.beginControlFlow("for (int $L = $L; $L < $L; $L++)", offsetName(), startName(), offsetName(), endName(), offsetName());
        skipNullElement(builder);
        read(builder, blockName(), offsetName());
    }

    /** Skips the value slot at the loop offset when it is a {@code null} element: an aggregation skips nulls. */
    public void skipNullElement(MethodSpec.Builder builder) {
        builder.beginControlFlow("if ($L && $L.isNullElement($L))", nullElementsName(), blockName(), offsetName());
        builder.addStatement("continue");
        builder.endControlFlow();
    }

    @Override
    public void endBlockProcessingLoop(MethodSpec.Builder builder) {
        builder.endControlFlow();
    }

    static void skipNull(MethodSpec.Builder builder, String value) {
        // null, or a lone null element: Block#isNullOrLoneNullElement owns that rule
        builder.beginControlFlow("if ($N.isNullOrLoneNullElement(p))", value);
        {
            builder.addStatement("result.appendNull()");
            builder.addStatement("continue position");
        }
        builder.endControlFlow();
        builder.beginControlFlow("switch ($N.getValueCount(p))", value);
        {
            builder.addCode("case 1:\n");
            builder.addStatement("    break");

            builder.addCode("default:\n");
            builder.addStatement(
                // TODO: try to use SingleValueQuery.MULTI_VALUE_WARNING?
                "    warnings().registerException(new $T(\"single-value function encountered multi-value\"))",
                IllegalArgumentException.class
            );
            builder.addStatement("    result.appendNull()");
            builder.addStatement("    continue position");
        }
        builder.endControlFlow();
    }
}
