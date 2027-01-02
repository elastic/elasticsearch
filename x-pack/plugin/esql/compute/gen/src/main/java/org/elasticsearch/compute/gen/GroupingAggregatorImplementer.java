/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.gen;

import com.squareup.javapoet.ArrayTypeName;
import com.squareup.javapoet.ClassName;
import com.squareup.javapoet.CodeBlock;
import com.squareup.javapoet.FieldSpec;
import com.squareup.javapoet.JavaFile;
import com.squareup.javapoet.MethodSpec;
import com.squareup.javapoet.TypeName;
import com.squareup.javapoet.TypeSpec;

import org.elasticsearch.compute.ann.Aggregator;
import org.elasticsearch.compute.ann.IntermediateState;
import org.elasticsearch.compute.gen.AggregatorImplementer.AggregationState;
import org.elasticsearch.compute.gen.argument.Argument;
import org.elasticsearch.compute.gen.argument.BlockArgument;
import org.elasticsearch.compute.gen.argument.PositionArgument;
import org.elasticsearch.compute.gen.argument.StandardArgument;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import javax.lang.model.element.ElementKind;
import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.Modifier;
import javax.lang.model.element.TypeElement;
import javax.lang.model.type.TypeMirror;
import javax.lang.model.util.Elements;

import static java.util.stream.Collectors.joining;
import static org.elasticsearch.compute.gen.Methods.optionalStaticMethod;
import static org.elasticsearch.compute.gen.Methods.requireAnyArgs;
import static org.elasticsearch.compute.gen.Methods.requireAnyType;
import static org.elasticsearch.compute.gen.Methods.requireArgs;
import static org.elasticsearch.compute.gen.Methods.requireArgsStartsWith;
import static org.elasticsearch.compute.gen.Methods.requireName;
import static org.elasticsearch.compute.gen.Methods.requirePrimitiveOrImplements;
import static org.elasticsearch.compute.gen.Methods.requireStaticMethod;
import static org.elasticsearch.compute.gen.Methods.requireType;
import static org.elasticsearch.compute.gen.Methods.requireVoidType;
import static org.elasticsearch.compute.gen.Methods.vectorAccessorName;
import static org.elasticsearch.compute.gen.Types.AGGREGATOR_MODE;
import static org.elasticsearch.compute.gen.Types.BIG_ARRAYS;
import static org.elasticsearch.compute.gen.Types.BLOCK;
import static org.elasticsearch.compute.gen.Types.BLOCK_ARRAY;
import static org.elasticsearch.compute.gen.Types.BOOLEAN_VECTOR;
import static org.elasticsearch.compute.gen.Types.BYTES_REF;
import static org.elasticsearch.compute.gen.Types.BYTES_REF_SEQUENCE;
import static org.elasticsearch.compute.gen.Types.CIRCUIT_BREAKER;
import static org.elasticsearch.compute.gen.Types.DRIVER_CONTEXT;
import static org.elasticsearch.compute.gen.Types.ELEMENT_TYPE;
import static org.elasticsearch.compute.gen.Types.GROUPING_AGGREGATOR_EVALUATOR_CONTEXT;
import static org.elasticsearch.compute.gen.Types.GROUPING_AGGREGATOR_FUNCTION;
import static org.elasticsearch.compute.gen.Types.GROUPING_AGGREGATOR_FUNCTION_ADD_INPUT;
import static org.elasticsearch.compute.gen.Types.GROUPING_AGGREGATOR_FUNCTION_PREPARED_FOR_EVALUATION;
import static org.elasticsearch.compute.gen.Types.INTERMEDIATE_STATE_DESC;
import static org.elasticsearch.compute.gen.Types.INT_ARRAY_BLOCK;
import static org.elasticsearch.compute.gen.Types.INT_BIG_ARRAY_BLOCK;
import static org.elasticsearch.compute.gen.Types.INT_BLOCK;
import static org.elasticsearch.compute.gen.Types.INT_VECTOR;
import static org.elasticsearch.compute.gen.Types.LIST_AGG_FUNC_DESC;
import static org.elasticsearch.compute.gen.Types.LIST_INTEGER;
import static org.elasticsearch.compute.gen.Types.PAGE;
import static org.elasticsearch.compute.gen.Types.SEEN_GROUP_IDS;
import static org.elasticsearch.compute.gen.Types.WARNINGS;
import static org.elasticsearch.compute.gen.Types.blockType;
import static org.elasticsearch.compute.gen.Types.vectorType;

/**
 * Implements "GroupingAggregationFunction" from a class containing static methods
 * annotated with {@link Aggregator}.
 * <p>The goal here is the implement an GroupingAggregationFunction who's inner loops
 * don't contain any {@code invokevirtual}s. Instead, we generate a class
 * that calls static methods in the inner loops.
 * <p>A secondary goal is to make the generated code as readable, debuggable,
 * and break-point-able as possible.
 */
public class GroupingAggregatorImplementer {
    private static final List<ClassName> GROUP_IDS_CLASSES = List.of(INT_ARRAY_BLOCK, INT_BIG_ARRAY_BLOCK, INT_VECTOR);
    private static final ClassName PARTITIONED_STATE = GROUPING_AGGREGATOR_FUNCTION.nestedClass("PartitionedState");
    private static final ClassName PARTITION_SPLITTER = GROUPING_AGGREGATOR_FUNCTION.nestedClass("PartitionSplitter");
    private static final ClassName STREAM_INPUT = ClassName.get("org.elasticsearch.common.io.stream", "StreamInput");

    private final TypeElement declarationType;
    private final List<TypeMirror> warnExceptions;
    private final ExecutableElement init;
    private final ExecutableElement combine;
    private final boolean combineOnState;
    private final ExecutableElement prepareEvaluateIntermediate;
    private final ExecutableElement prepareEvaluateFinal;
    private final List<Parameter> createParameters;
    private final ClassName implementation;
    private final List<AggregatorImplementer.IntermediateStateDesc> intermediateState;

    private final AggregationState aggState;
    /**
     * The input arguments to the combine method, excluding the {@link PositionArgument} which is filtered out.
     * Its original index in the combine signature is stored in {@link #positionParamIndex}.
     */
    private final List<Argument> aggParams;
    private final int positionParamIndex;
    private final boolean anyArgumentSupportsVectors;
    private final boolean processNulls;
    private final boolean supportsPartitioning;
    /** Whether the per-group state is bounded: this alone makes the function freeze-eligible. */
    private final boolean boundedState;
    private final boolean hasCombinePartition;
    private final boolean hasReadPartition;
    /**
     * Whether partitions of this function's state can be written and read back: true when the declaration has a static
     * {@code readPartition} or the grouping state has one. Families without a codec keep their partitions in memory.
     */
    private final boolean hasPartitionCodec;
    private final boolean hasEstimatedStateBytes;
    /**
     * True when partition values are {@code BytesRefSequence} and must be merged via
     * {@code combineIntermediate} rather than {@code combine}. This applies when the state
     * is non-primitive but the first input argument is not {@code BytesRef} — meaning
     * {@code combine} cannot accept a serialized partition value directly.
     */
    private final boolean useIntermediateForPartitions;

    public GroupingAggregatorImplementer(
        Elements elements,
        javax.lang.model.util.Types types,
        TypeElement declarationType,
        IntermediateState[] interStateAnno,
        List<TypeMirror> warnExceptions,
        boolean processNulls,
        boolean supportsPartitioning,
        boolean boundedState
    ) {
        this.declarationType = declarationType;
        this.boundedState = boundedState;
        this.warnExceptions = warnExceptions;

        this.init = requireStaticMethod(
            declarationType,
            requirePrimitiveOrImplements(elements, Types.GROUPING_AGGREGATOR_STATE),
            requireName("init", "initGrouping"),
            requireAnyArgs("<arbitrary init arguments>")
        );
        this.aggState = AggregationState.create(elements, init.getReturnType(), warnExceptions.isEmpty() == false, true);

        this.combine = requireStaticMethod(
            declarationType,
            aggState.declaredType().isPrimitive() ? requireType(aggState.declaredType()) : requireVoidType(),
            requireName("combine"),
            combineArgs(aggState)
        );
        this.combineOnState = optionalStaticMethod(
            declarationType,
            requireVoidType(),
            requireName("combine"),
            requireArgs(requireType(aggState.type()), requireType(TypeName.INT), requireAnyType("<aggregation input column type>"))
        ) != null;
        this.prepareEvaluateIntermediate = optionalStaticMethod(
            declarationType,
            requireType(GROUPING_AGGREGATOR_FUNCTION_PREPARED_FOR_EVALUATION),
            requireName("prepareEvaluateIntermediate"),
            requireArgs(requireType(aggState.type()), requireType(INT_VECTOR), requireType(GROUPING_AGGREGATOR_EVALUATOR_CONTEXT))
        );
        this.prepareEvaluateFinal = optionalStaticMethod(
            declarationType,
            requireType(GROUPING_AGGREGATOR_FUNCTION_PREPARED_FOR_EVALUATION),
            requireName("prepareEvaluateFinal"),
            requireArgs(requireType(aggState.type()), requireType(INT_VECTOR), requireType(GROUPING_AGGREGATOR_EVALUATOR_CONTEXT))
        );

        List<Argument> allCombineArgs = combine.getParameters().stream().skip(aggState.declaredType().isPrimitive() ? 1 : 2).map(v -> {
            Argument a = Argument.fromParameter(types, v);
            if ((a instanceof StandardArgument || a instanceof BlockArgument || a instanceof PositionArgument) == false) {
                throw new IllegalArgumentException("unsupported argument [" + declarationType + "][" + a + "]");
            }
            return a;
        }).toList();
        int posIdx = -1;
        for (int i = 0; i < allCombineArgs.size(); i++) {
            if (allCombineArgs.get(i) instanceof PositionArgument) {
                posIdx = i;
                break;
            }
        }
        this.positionParamIndex = posIdx;
        this.aggParams = allCombineArgs.stream().filter(a -> a instanceof PositionArgument == false).toList();

        this.anyArgumentSupportsVectors = aggParams.stream().anyMatch(a -> a instanceof StandardArgument && a.supportsVectorReadAccess());
        this.processNulls = processNulls;
        this.supportsPartitioning = supportsPartitioning;
        this.hasCombinePartition = optionalStaticMethod(
            declarationType,
            requireVoidType(),
            requireName("combinePartition"),
            requireArgs(
                requireType(aggState.type()),
                requireType(PARTITIONED_STATE),
                requireType(TypeName.INT),
                requireType(TypeName.BOOLEAN),
                requireType(ArrayTypeName.of(TypeName.INT)),
                requireType(TypeName.INT)
            )
        ) != null;
        this.hasReadPartition = optionalStaticMethod(
            declarationType,
            requireType(PARTITIONED_STATE),
            requireName("readPartition"),
            requireArgs(requireType(STREAM_INPUT), requireType(TypeName.INT), requireType(CIRCUIT_BREAKER))
        ) != null;
        this.hasPartitionCodec = supportsPartitioning
            && (hasReadPartition
                || elements.getAllMembers(elements.getTypeElement(aggState.type().toString()))
                    .stream()
                    .anyMatch(e -> e.getKind() == ElementKind.METHOD && e.getSimpleName().contentEquals("readPartition")));
        this.hasEstimatedStateBytes = optionalStaticMethod(
            declarationType,
            requireType(TypeName.LONG),
            requireName("estimatedStateBytesForPartitioning"),
            requireArgs(requireType(aggState.type()))
        ) != null;
        this.useIntermediateForPartitions = supportsPartitioning
            && aggState.declaredType().isPrimitive() == false
            && (aggParams.isEmpty() || (aggParams.get(0) instanceof StandardArgument sa && sa.type().equals(BYTES_REF)) == false);
        if (supportsPartitioning && combineOnState == false && useIntermediateForPartitions == false) {
            throw new IllegalArgumentException(
                "["
                    + declarationType
                    + "] requests partitioning; it must declare public static void combine("
                    + aggState.type()
                    + ", int groupId, <value>)"
            );
        }

        this.createParameters = init.getParameters()
            .stream()
            .map(Parameter::from)
            .filter(
                f -> false == f.type().equals(BIG_ARRAYS) && false == f.type().equals(DRIVER_CONTEXT) && false == f.type().equals(WARNINGS)
            )
            .collect(Collectors.toList());

        this.implementation = ClassName.get(
            elements.getPackageOf(declarationType).toString(),
            (declarationType.getSimpleName() + "GroupingAggregatorFunction").replace("AggregatorGroupingAggregator", "GroupingAggregator")
        );

        this.intermediateState = Arrays.stream(interStateAnno)
            .map(AggregatorImplementer.IntermediateStateDesc::newIntermediateStateDesc)
            .toList();
    }

    private static Methods.ArgumentMatcher combineArgs(AggregationState aggState) {
        if (aggState.declaredType().isPrimitive()) {
            return requireArgs(requireType(aggState.declaredType()), requireAnyType("<aggregation input column type>"));
        } else {
            return requireArgsStartsWith(
                requireType(aggState.declaredType()),
                requireType(TypeName.INT),
                requireAnyType("<aggregation input column type>")
            );
        }
    }

    public ClassName implementation() {
        return implementation;
    }

    List<Parameter> createParameters() {
        return createParameters;
    }

    boolean boundedState() {
        return boundedState;
    }

    boolean supportsPartitioning() {
        return supportsPartitioning;
    }

    boolean hasWarningsObject() {
        return warnExceptions.isEmpty() == false || init.getParameters().stream().anyMatch(p -> TypeName.get(p.asType()).equals(WARNINGS));
    }

    private boolean hasSeen() {
        return intermediateState.stream().anyMatch(s -> s.name().equals("seen") && s.elementType().equals("BOOLEAN"));
    }

    public JavaFile sourceFile() {
        JavaFile.Builder builder = JavaFile.builder(implementation.packageName(), type());
        builder.addFileComment("""
            Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
            or more contributor license agreements. Licensed under the Elastic License
            2.0; you may not use this file except in compliance with the Elastic License
            2.0.""");
        return builder.build();
    }

    private TypeSpec type() {
        TypeSpec.Builder builder = TypeSpec.classBuilder(implementation);
        builder.addJavadoc("{@link $T} implementation for {@link $T}.\n", GROUPING_AGGREGATOR_FUNCTION, declarationType);
        builder.addJavadoc("This class is generated. Edit {@code " + getClass().getSimpleName() + "} instead.");
        builder.addModifiers(Modifier.PUBLIC, Modifier.FINAL);
        builder.addSuperinterface(GROUPING_AGGREGATOR_FUNCTION);
        builder.addField(
            FieldSpec.builder(LIST_AGG_FUNC_DESC, "INTERMEDIATE_STATE_DESC", Modifier.PRIVATE, Modifier.STATIC, Modifier.FINAL)
                .initializer(initIntermediateStateDescription())
                .build()
        );
        builder.addField(aggState.type(), "state", Modifier.PRIVATE, Modifier.FINAL);
        if (hasWarningsObject()) {
            builder.addField(WARNINGS, "warnings", Modifier.PRIVATE, Modifier.FINAL);
        }
        builder.addField(LIST_INTEGER, "channels", Modifier.PRIVATE, Modifier.FINAL);
        builder.addField(DRIVER_CONTEXT, "driverContext", Modifier.PRIVATE, Modifier.FINAL);

        for (Parameter p : createParameters) {
            builder.addField(p.type(), p.name(), Modifier.PRIVATE, Modifier.FINAL);
        }

        builder.addMethod(ctor());
        builder.addMethod(intermediateStateDesc());
        builder.addMethod(intermediateBlockCount());
        builder.addMethod(prepareProcessRawInputPage());
        for (ClassName groupIdClass : GROUP_IDS_CLASSES) {
            builder.addMethod(addRawInputLoop(groupIdClass, false));
            if (anyArgumentSupportsVectors) {
                builder.addMethod(addRawInputLoop(groupIdClass, true));
            }
            builder.addMethod(addIntermediateInput(groupIdClass));
        }
        if (hasSeen()) {
            builder.addMethod(prepareProcessIntermediateInputPage());
        }
        builder.addMethod(maybeEnableGroupIdTracking());
        builder.addMethod(selectedMayContainUnseenGroups());
        builder.addMethod(prepareEvaluateIntermediate());
        if (prepareEvaluateIntermediate == null) {
            builder.addMethod(evaluateIntermediate());
        }
        builder.addMethod(prepareEvaluateFinal());
        if (prepareEvaluateFinal == null) {
            builder.addMethod(evaluateFinal());
        }
        if (supportsPartitioning) {
            builder.addMethod(maybeEnsureCapacity());
            builder.addMethod(supportPartitioning());
            builder.addMethod(createPartitioningSplitter());
            builder.addMethod(combinePartition());
            if (hasEstimatedStateBytes) {
                builder.addMethod(estimatedStateBytesForPartitioning());
            }
            if (hasPartitionCodec) {
                builder.addMethod(supportsPartitionCodec());
                builder.addMethod(readPartition());
            }
        }
        if (boundedState) {
            builder.addMethod(freezeEligible());
        }
        builder.addMethod(toStringMethod());
        builder.addMethod(close());
        return builder.build();
    }

    private CodeBlock initIntermediateStateDescription() {
        CodeBlock.Builder builder = CodeBlock.builder();
        builder.add("List.of(");
        boolean addComma = false;
        for (var interState : intermediateState) {
            if (addComma) builder.add(",");
            builder.add("$Wnew $T($S, $T." + interState.elementType() + ")", INTERMEDIATE_STATE_DESC, interState.name(), ELEMENT_TYPE);
            addComma = true;
        }
        builder.add("$W$W)");
        return builder.build();
    }

    private MethodSpec ctor() {
        MethodSpec.Builder builder = MethodSpec.constructorBuilder();
        if (hasWarningsObject()) {
            builder.addParameter(WARNINGS, "warnings");
        }
        builder.addParameter(LIST_INTEGER, "channels");
        builder.addParameter(DRIVER_CONTEXT, "driverContext");

        for (Parameter p : createParameters) {
            builder.addParameter(p.type(), p.name());
            builder.addStatement("this.$N = $N", p.name(), p.name());
        }

        if (hasWarningsObject()) {
            builder.addStatement("this.warnings = warnings");
        }
        builder.addStatement("this.channels = channels");
        builder.addStatement("this.state = $L", initState());
        builder.addStatement("this.driverContext = driverContext");
        return builder.build();
    }

    private CodeBlock initState() {
        String initParametersCall = init.getParameters().stream().map(p -> {
            TypeName type = TypeName.get(p.asType());
            if (type.equals(BIG_ARRAYS)) {
                return "driverContext.bigArrays()";
            }
            if (type.equals(WARNINGS)) {
                return "warnings";
            }
            return p.getSimpleName().toString();
        }).collect(joining(", "));
        CodeBlock.Builder builder = CodeBlock.builder();
        if (aggState.declaredType().isPrimitive()) {
            builder.add(
                warnExceptions.isEmpty()
                    ? "new $T(driverContext.bigArrays(), driverContext.breaker(), $T.$L($L))"
                    : "new $T(driverContext.bigArrays(), $T.$L($L))",
                aggState.type(),
                declarationType,
                init.getSimpleName(),
                initParametersCall
            );
        } else {
            builder.add("$T.$L($L)", declarationType, init.getSimpleName(), initParametersCall);
        }
        return builder.build();
    }

    private MethodSpec intermediateStateDesc() {
        MethodSpec.Builder builder = MethodSpec.methodBuilder("intermediateStateDesc");
        builder.addModifiers(Modifier.PUBLIC, Modifier.STATIC).returns(LIST_AGG_FUNC_DESC);
        builder.addStatement("return INTERMEDIATE_STATE_DESC");
        return builder.build();
    }

    private MethodSpec intermediateBlockCount() {
        MethodSpec.Builder builder = MethodSpec.methodBuilder("intermediateBlockCount");
        builder.addAnnotation(Override.class).addModifiers(Modifier.PUBLIC).returns(TypeName.INT);
        builder.addStatement("return INTERMEDIATE_STATE_DESC.size()");
        return builder.build();
    }

    /**
     * Prepare to process a single raw input page.
     */
    private MethodSpec prepareProcessRawInputPage() {
        MethodSpec.Builder builder = MethodSpec.methodBuilder("prepareProcessRawInputPage");
        builder.addAnnotation(Override.class).addModifiers(Modifier.PUBLIC).returns(GROUPING_AGGREGATOR_FUNCTION_ADD_INPUT);
        builder.addParameter(SEEN_GROUP_IDS, "seenGroupIds").addParameter(PAGE, "page");

        for (int i = 0; i < aggParams.size(); i++) {
            Argument a = aggParams.get(i);
            builder.addStatement("$T $L = page.getBlock(channels.get($L))", a.dataType(true), a.blockName(), i);
        }
        for (Argument a : aggParams) {
            // Standard arguments never accept nulls, so we can always skip if they are all-null
            if (processNulls == false || a instanceof StandardArgument) {
                builder.beginControlFlow("if ($L.areAllValuesNull())", a.blockName());
                builder.addCode("""
                    /*
                     * All values are null so we can skip processing this block. But we
                     * still need to track that some groups may not have been seen
                     * so that they are initialized to null when we read their values.
                     */
                    """);
                builder.addStatement("state.enableGroupIdTracking(seenGroupIds)");
                builder.addStatement("return null");
                builder.endControlFlow();
            }
        }

        String groupIdTrackingStatement = "maybeEnableGroupIdTracking(seenGroupIds, "
            + aggParams.stream().map(Argument::blockName).collect(joining(", "))
            + ")";

        if (anyArgumentSupportsVectors) {

            for (Argument a : aggParams) {
                if (a instanceof StandardArgument && a.supportsVectorReadAccess()) {
                    builder.addStatement("$T $L = $L.asVector()", vectorType(a.elementType()), a.vectorName(), a.blockName());
                    builder.beginControlFlow("if ($L == null)", a.vectorName());
                    {
                        builder.addStatement(groupIdTrackingStatement);
                        returnAddInput(builder, false);
                    }
                    builder.endControlFlow();
                }
            }
            returnAddInput(builder, true);
        } else {
            builder.addStatement(groupIdTrackingStatement);
            returnAddInput(builder, false);
        }
        return builder.build();
    }

    private void returnAddInput(MethodSpec.Builder builder, boolean valuesAreVector) {
        if (shouldWrapAddInput(valuesAreVector)) {
            builder.addStatement("var addInput = $L", addInput(valuesAreVector));

            StringBuilder pattern = new StringBuilder("return $T.wrapAddInput(addInput, state");
            List<Object> params = new ArrayList<>();
            params.add(declarationType);
            for (Argument a : aggParams) {
                pattern.append(", $L");
                if (a instanceof BlockArgument) {
                    params.add(a.blockName());
                } else {
                    params.add(valuesAreVector && a.supportsVectorReadAccess() ? a.vectorName() : a.blockName());
                }
            }
            pattern.append(")");
            builder.addStatement(pattern.toString(), params.toArray());
        } else {
            builder.addStatement("return $L", addInput(valuesAreVector));
        }
    }

    private MethodSpec maybeEnableGroupIdTracking() {
        MethodSpec.Builder builder = MethodSpec.methodBuilder("maybeEnableGroupIdTracking");
        builder.addModifiers(Modifier.PRIVATE).returns(TypeName.VOID);
        builder.addParameter(SEEN_GROUP_IDS, "seenGroupIds");
        for (Argument a : aggParams) {
            builder.addParameter(a.dataType(true), a.blockName());
        }

        for (Argument a : aggParams) {
            builder.beginControlFlow("if ($L.mayHaveNulls())", a.blockName());
            builder.addCode("""
                /*
                 * Some values in the block are null so some group ids may not
                 * be seen. We need to track which ones so we can initialize
                 * them to null when we read their values.
                 */
                """);
            builder.addStatement("state.enableGroupIdTracking(seenGroupIds)");
            builder.endControlFlow();
        }

        return builder.build();
    }

    /**
     * Generate an {@code AddInput} implementation. That's a collection path optimized for the input data.
     */
    private TypeSpec addInput(boolean valuesAreVector) {
        TypeSpec.Builder typeBuilder = TypeSpec.anonymousClassBuilder("");
        typeBuilder.addSuperinterface(GROUPING_AGGREGATOR_FUNCTION_ADD_INPUT);

        for (ClassName groupIdsType : GROUP_IDS_CLASSES) {
            MethodSpec.Builder builder = MethodSpec.methodBuilder("add").addAnnotation(Override.class).addModifiers(Modifier.PUBLIC);
            builder.addParameter(TypeName.INT, "positionOffset").addParameter(groupIdsType, "groupIds");

            StringBuilder pattern = new StringBuilder("addRawInput(positionOffset, groupIds");
            List<Object> params = new ArrayList<>();
            for (Argument a : aggParams) {
                pattern.append(", $L");
                if (a instanceof BlockArgument) {
                    params.add(a.blockName());
                } else {
                    params.add(valuesAreVector && a.supportsVectorReadAccess() ? a.vectorName() : a.blockName());
                }
            }
            pattern.append(")");
            builder.addStatement(pattern.toString(), params.toArray());

            typeBuilder.addMethod(builder.build());
        }

        MethodSpec.Builder close = MethodSpec.methodBuilder("close").addAnnotation(Override.class).addModifiers(Modifier.PUBLIC);
        typeBuilder.addMethod(close.build());

        return typeBuilder.build();
    }

    /**
     * Generate an {@code addRawInput} method to perform the actual aggregation.
     * @param groupsType The type of the group key, always {@code IntBlock} or {@code IntVector}
     * @param valuesAreVector Are the value a {@code Vector} (true) or a {@code Block} (false)
     */
    private MethodSpec addRawInputLoop(TypeName groupsType, boolean valuesAreVector) {
        boolean groupsIsBlock = groupsType.toString().endsWith("Block");
        MethodSpec.Builder builder = MethodSpec.methodBuilder("addRawInput");
        builder.addModifiers(Modifier.PRIVATE);
        builder.addParameter(TypeName.INT, "positionOffset").addParameter(groupsType, "groups");

        for (Argument a : aggParams) {
            if (a instanceof BlockArgument) {
                builder.addParameter(a.dataType(true), a.blockName());
            } else {
                TypeName typeName = a.type();
                boolean isVector = valuesAreVector && a.supportsVectorReadAccess();
                builder.addParameter(isVector ? vectorType(typeName) : blockType(typeName), isVector ? a.vectorName() : a.blockName());
            }
        }
        for (Argument a : aggParams) {
            if (a.scratchType() != null) {
                // Add scratch var that will be used for some blocks/vectors, e.g. for bytes_ref
                builder.addStatement("$T $L = new $T()", a.scratchType(), a.scratchName(), a.scratchType());
            }
        }

        builder.beginControlFlow("for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++)");
        {
            if (groupsIsBlock) {
                builder.beginControlFlow("if (groups.isNull(groupPosition))");
                builder.addStatement("continue");
                builder.endControlFlow();
            }
            builder.addStatement("int valuesPosition = groupPosition + positionOffset");
            if (valuesAreVector == false) {
                for (Argument a : aggParams) {
                    if (a instanceof StandardArgument) {
                        builder.beginControlFlow("if ($L.isNull(valuesPosition))", a.blockName());
                        builder.addStatement("continue");
                        builder.endControlFlow();
                    }
                }
            }

            if (groupsIsBlock) {
                builder.addStatement("int groupStart = groups.getFirstValueIndex(groupPosition)");
                builder.addStatement("int groupEnd = groupStart + groups.getValueCount(groupPosition)");
                builder.beginControlFlow("for (int g = groupStart; g < groupEnd; g++)");
                builder.addStatement("int groupId = groups.getInt(g)");
            } else {
                builder.addStatement("int groupId = groups.getInt(groupPosition)");
            }

            if (warnExceptions.isEmpty() == false) {
                builder.beginControlFlow("if (state.hasFailed(groupId))");
                builder.addStatement("continue");
                builder.endControlFlow();
            }

            // Read all vector arguments first, they don't need to be read in nested loops
            for (Argument a : aggParams) {
                if (valuesAreVector && a instanceof StandardArgument && a.supportsVectorReadAccess()) {
                    a.read(builder, a.vectorName(), "valuesPosition");
                }
            }
            // Then read all remaining arguments with nested loops
            for (Argument a : aggParams) {
                if (a instanceof StandardArgument && (valuesAreVector == false || a.supportsVectorReadAccess() == false)) {
                    builder.addStatement("int $L = $L.getFirstValueIndex(valuesPosition)", a.startName(), a.blockName());
                    builder.addStatement("int $L = $L + $L.getValueCount(valuesPosition)", a.endName(), a.startName(), a.blockName());
                    builder.beginControlFlow(
                        "for (int $L = $L; $L < $L; $L++)",
                        a.offsetName(),
                        a.startName(),
                        a.offsetName(),
                        a.endName(),
                        a.offsetName()
                    );
                    a.read(builder, a.blockName(), a.offsetName());
                }
            }
            combineRawInput(builder);
            for (Argument a : aggParams) {
                if (a instanceof StandardArgument && (valuesAreVector == false || a.supportsVectorReadAccess() == false)) {
                    builder.endControlFlow();
                }
            }

            if (groupsIsBlock) {
                builder.endControlFlow();
            }
        }
        builder.endControlFlow();
        return builder.build();
    }

    private void combineRawInput(MethodSpec.Builder builder) {
        TypeName returnType = TypeName.get(combine.getReturnType());
        warningsBlock(builder, () -> invokeCombineRawInput(returnType, builder));
    }

    private void invokeCombineRawInput(TypeName returnType, MethodSpec.Builder builder) {
        StringBuilder pattern = new StringBuilder();
        List<Object> params = new ArrayList<>();

        if (returnType.isPrimitive() && combineOnState == false) {
            pattern.append("state.set(groupId, $T.combine(state.getOrDefault(groupId)");
            params.add(declarationType);
        } else {
            pattern.append("$T.combine(state, groupId");
            params.add(declarationType);
        }
        for (int i = 0; i < aggParams.size(); i++) {
            if (positionParamIndex == i) {
                pattern.append(", valuesPosition");
            }
            Argument a = aggParams.get(i);
            pattern.append(", $L");
            if (a instanceof BlockArgument) {
                params.add(a.blockName());
            } else {
                params.add(a.valueName());
            }
        }
        if (positionParamIndex >= aggParams.size()) {
            pattern.append(", valuesPosition");
        }
        if (returnType.isPrimitive() && combineOnState == false) {
            pattern.append(")");
        }
        pattern.append(")");
        builder.addStatement(pattern.toString(), params.toArray());
    }

    private boolean shouldWrapAddInput(boolean valuesAreVector) {
        return optionalStaticMethod(
            declarationType,
            requireType(GROUPING_AGGREGATOR_FUNCTION_ADD_INPUT),
            requireName("wrapAddInput"),
            requireArgs(
                Stream.concat(
                    Stream.of(requireType(GROUPING_AGGREGATOR_FUNCTION_ADD_INPUT), requireType(aggState.type())),
                    aggParams.stream().map(a -> {
                        if (a instanceof BlockArgument) {
                            return requireType(a.type());
                        }
                        TypeName typeName = a.type();
                        return requireType(valuesAreVector && a.supportsVectorReadAccess() ? vectorType(typeName) : blockType(typeName));
                    })
                ).toArray(Methods.TypeMatcher[]::new)
            )
        ) != null;
    }

    private void warningsBlock(MethodSpec.Builder builder, Runnable block) {
        if (warnExceptions.isEmpty() == false) {
            builder.beginControlFlow("try");
        }
        block.run();
        if (warnExceptions.isEmpty() == false) {
            String catchPattern = "catch (" + warnExceptions.stream().map(m -> "$T").collect(Collectors.joining(" | ")) + " e)";
            builder.nextControlFlow(catchPattern, warnExceptions.stream().map(TypeName::get).toArray());
            builder.addStatement("warnings.registerException(e)");
            builder.addStatement("state.setFailed(groupId)");
            builder.endControlFlow();
        }
    }

    private MethodSpec prepareProcessIntermediateInputPage() {
        MethodSpec.Builder builder = MethodSpec.methodBuilder("prepareProcessIntermediateInputPage");
        builder.addAnnotation(Override.class).addModifiers(Modifier.PUBLIC).returns(GROUPING_AGGREGATOR_FUNCTION_ADD_INPUT);
        builder.addParameter(SEEN_GROUP_IDS, "seenGroupIds");
        builder.addParameter(PAGE, "page");

        int seenIndex = -1;
        for (int i = 0; i < intermediateState.size(); i++) {
            if (intermediateState.get(i).name().equals("seen")) {
                seenIndex = i;
                break;
            }
        }
        builder.addStatement("$T seen = (($T) page.getBlock(channels.get($L))).asVector()", BOOLEAN_VECTOR, Types.BOOLEAN_BLOCK, seenIndex);
        builder.beginControlFlow("if (seen == null || seen.isConstant() == false || seen.getBoolean(0) == false)");
        builder.addStatement("state.enableGroupIdTracking(seenGroupIds)");
        builder.endControlFlow();

        builder.addStatement("return new $T.IntermediateAddInput(this, seenGroupIds, page)", GROUPING_AGGREGATOR_FUNCTION);
        return builder.build();
    }

    private MethodSpec selectedMayContainUnseenGroups() {
        MethodSpec.Builder builder = MethodSpec.methodBuilder("selectedMayContainUnseenGroups");
        builder.addAnnotation(Override.class).addModifiers(Modifier.PUBLIC);
        builder.addParameter(SEEN_GROUP_IDS, "seenGroupIds");
        builder.addStatement("state.enableGroupIdTracking(seenGroupIds)");
        return builder.build();
    }

    private MethodSpec addIntermediateInput(TypeName groupsType) {
        boolean groupsIsBlock = groupsType.toString().endsWith("Block");
        MethodSpec.Builder builder = MethodSpec.methodBuilder("addIntermediateInput");
        builder.addAnnotation(Override.class).addModifiers(Modifier.PUBLIC);
        builder.addParameter(TypeName.INT, "positionOffset");
        builder.addParameter(groupsType, "groups");
        builder.addParameter(PAGE, "page");

        if (hasSeen() == false) {
            builder.addStatement("state.enableGroupIdTracking(new $T.Empty())", SEEN_GROUP_IDS);
        }
        builder.addStatement("assert channels.size() == intermediateBlockCount()");

        int count = 0;
        for (var interState : intermediateState) {
            interState.assignToVariable(builder, count, processNulls);
            count++;
        }
        final String first = intermediateState.get(0).name();
        if (intermediateState.size() > 1) {
            builder.addStatement(
                "assert "
                    + intermediateState.stream()
                        .map(AggregatorImplementer.IntermediateStateDesc::name)
                        .skip(1)
                        .map(s -> first + ".getPositionCount() == " + s + ".getPositionCount()")
                        .collect(joining(" && "))
            );
        }
        var bulkCombineIntermediateMethod = optionalStaticMethod(
            declarationType,
            requireVoidType(),
            requireName("combineIntermediate"),
            requireArgs(
                Stream.concat(
                    // aggState, positionOffset, groupIds
                    Stream.of(aggState.declaredType(), TypeName.INT, groupsIsBlock ? INT_BLOCK : INT_VECTOR),
                    intermediateState.stream().map(AggregatorImplementer.IntermediateStateDesc::combineArgType)
                ).map(Methods::requireType).toArray(Methods.TypeMatcher[]::new)
            )
        );
        if (bulkCombineIntermediateMethod != null) {
            var states = intermediateState.stream()
                .map(AggregatorImplementer.IntermediateStateDesc::name)
                .collect(Collectors.joining(", "));
            builder.addStatement("$T.combineIntermediate(state, positionOffset, groups, " + states + ")", declarationType);
        } else {
            intermediateState.forEach(state -> state.addScratchDeclaration(builder));
            builder.beginControlFlow("for (int groupPosition = 0; groupPosition < groups.getPositionCount(); groupPosition++)");
            {
                if (groupsIsBlock) {
                    builder.beginControlFlow("if (groups.isNull(groupPosition))");
                    builder.addStatement("continue");
                    builder.endControlFlow();
                    builder.addStatement("int groupStart = groups.getFirstValueIndex(groupPosition)");
                    builder.addStatement("int groupEnd = groupStart + groups.getValueCount(groupPosition)");
                    builder.beginControlFlow("for (int g = groupStart; g < groupEnd; g++)");
                    builder.addStatement("int groupId = groups.getInt(g)");
                } else {
                    builder.addStatement("int groupId = groups.getInt(groupPosition)");
                }

                builder.addStatement("int valuesPosition = groupPosition + positionOffset");
                if (aggState.declaredType().isPrimitive()) {
                    if (warnExceptions.isEmpty()) {
                        assert intermediateState.size() == 2;
                        assert intermediateState.get(1).name().equals("seen");
                        builder.beginControlFlow("if (seen.getBoolean(valuesPosition))");
                    } else {
                        assert intermediateState.size() == 3;
                        assert intermediateState.get(1).name().equals("seen");
                        assert intermediateState.get(2).name().equals("failed");
                        builder.beginControlFlow("if (failed.getBoolean(valuesPosition))");
                        {
                            builder.addStatement("state.setFailed(groupId)");
                        }
                        builder.nextControlFlow("else if (seen.getBoolean(valuesPosition))");
                    }

                    warningsBlock(builder, () -> {
                        var name = intermediateState.get(0).name();
                        var vectorAccessor = vectorAccessorName(intermediateState.get(0).elementType());
                        if (combineOnState) {
                            builder.addStatement(
                                "$T.combine(state, groupId, $L.$L(valuesPosition))",
                                declarationType,
                                name,
                                vectorAccessor
                            );
                        } else {
                            builder.addStatement(
                                "state.set(groupId, $T.combine(state.getOrDefault(groupId), $L.$L(valuesPosition)))",
                                declarationType,
                                name,
                                vectorAccessor
                            );
                        }
                    });
                    builder.endControlFlow();
                } else {
                    var stateHasBlock = intermediateState.stream().anyMatch(AggregatorImplementer.IntermediateStateDesc::block);
                    requireStaticMethod(
                        declarationType,
                        requireVoidType(),
                        requireName("combineIntermediate"),
                        requireArgs(
                            Stream.of(
                                Stream.of(aggState.declaredType(), TypeName.INT), // aggState and groupId
                                intermediateState.stream().map(AggregatorImplementer.IntermediateStateDesc::combineArgType),
                                Stream.of(TypeName.INT).filter(p -> stateHasBlock) // position
                            ).flatMap(Function.identity()).map(Methods::requireType).toArray(Methods.TypeMatcher[]::new)
                        )
                    );

                    builder.addStatement(
                        "$T.combineIntermediate(state, groupId, "
                            + intermediateState.stream().map(desc -> desc.access("valuesPosition")).collect(joining(", "))
                            + (stateHasBlock ? ", valuesPosition" : "")
                            + ")",
                        declarationType
                    );
                }
                if (groupsIsBlock) {
                    builder.endControlFlow();
                }
                builder.endControlFlow();
            }
        }
        return builder.build();
    }

    private MethodSpec prepareEvaluateIntermediate() {
        MethodSpec.Builder builder = MethodSpec.methodBuilder("prepareEvaluateIntermediate");
        builder.addAnnotation(Override.class).addModifiers(Modifier.PUBLIC).addParameter(INT_VECTOR, "selected");
        builder.addParameter(GROUPING_AGGREGATOR_EVALUATOR_CONTEXT, "ctx");
        builder.returns(GROUPING_AGGREGATOR_FUNCTION_PREPARED_FOR_EVALUATION);
        if (prepareEvaluateIntermediate != null) {
            builder.addStatement("return $T.prepareEvaluateIntermediate(state, selected, ctx)", declarationType);
            return builder.build();
        }
        builder.addStatement("return this::evaluateIntermediate");
        return builder.build();
    }

    private MethodSpec evaluateIntermediate() {
        MethodSpec.Builder builder = MethodSpec.methodBuilder("evaluateIntermediate");
        builder.addModifiers(Modifier.PRIVATE)
            .addParameter(BLOCK_ARRAY, "blocks")
            .addParameter(TypeName.INT, "offset")
            .addParameter(INT_VECTOR, "selectedInPage");
        builder.addStatement("state.toIntermediate(blocks, offset, selectedInPage, driverContext)");
        return builder.build();
    }

    private MethodSpec prepareEvaluateFinal() {
        MethodSpec.Builder builder = MethodSpec.methodBuilder("prepareEvaluateFinal");
        builder.addAnnotation(Override.class).addModifiers(Modifier.PUBLIC).addParameter(INT_VECTOR, "selected");
        builder.addParameter(GROUPING_AGGREGATOR_EVALUATOR_CONTEXT, "ctx");
        builder.returns(GROUPING_AGGREGATOR_FUNCTION_PREPARED_FOR_EVALUATION);
        if (prepareEvaluateFinal != null) {
            builder.addStatement("return $T.prepareEvaluateFinal(state, selected, ctx)", declarationType);
            return builder.build();
        }
        builder.addStatement("return (blocks, offset, selectedInPage) -> evaluateFinal(blocks, offset, selectedInPage, ctx)");
        return builder.build();
    }

    private MethodSpec evaluateFinal() {
        MethodSpec.Builder builder = MethodSpec.methodBuilder("evaluateFinal");
        builder.addModifiers(Modifier.PRIVATE)
            .addParameter(BLOCK_ARRAY, "blocks")
            .addParameter(TypeName.INT, "offset")
            .addParameter(INT_VECTOR, "selectedInPage")
            .addParameter(GROUPING_AGGREGATOR_EVALUATOR_CONTEXT, "ctx");

        if (aggState.declaredType().isPrimitive()) {
            builder.addStatement("blocks[offset] = state.toValuesBlock(selectedInPage, driverContext)");
        } else {
            requireStaticMethod(
                declarationType,
                requireType(BLOCK),
                requireName("evaluateFinal"),
                requireArgs(
                    requireType(aggState.declaredType()),
                    requireType(INT_VECTOR),
                    requireType(GROUPING_AGGREGATOR_EVALUATOR_CONTEXT)
                )
            );
            builder.addStatement("blocks[offset] = $T.evaluateFinal(state, selectedInPage, ctx)", declarationType);
        }
        return builder.build();
    }

    private MethodSpec supportPartitioning() {
        return MethodSpec.methodBuilder("supportPartitioning")
            .addAnnotation(Override.class)
            .addModifiers(Modifier.PUBLIC)
            .addParameter(AGGREGATOR_MODE, "mode")
            .returns(TypeName.BOOLEAN)
            .addStatement("return true")
            .build();
    }

    /**
     * Emitted for a declaration with a bounded state that does not partition; one that partitions is eligible through
     * the interface's default.
     */
    private MethodSpec freezeEligible() {
        return MethodSpec.methodBuilder("freezeEligible")
            .addAnnotation(Override.class)
            .addModifiers(Modifier.PUBLIC)
            .returns(TypeName.BOOLEAN)
            .addStatement("return true")
            .build();
    }

    private MethodSpec createPartitioningSplitter() {
        return MethodSpec.methodBuilder("createPartitioningSplitter")
            .addAnnotation(Override.class)
            .addModifiers(Modifier.PUBLIC)
            .addParameter(CIRCUIT_BREAKER, "breaker")
            .returns(PARTITION_SPLITTER)
            .addStatement("return state.createPartitioningSplitter(breaker)")
            .build();
    }

    private MethodSpec maybeEnsureCapacity() {
        return MethodSpec.methodBuilder("maybeEnsureCapacity")
            .addAnnotation(Override.class)
            .addModifiers(Modifier.PUBLIC)
            .addParameter(TypeName.INT, "size")
            .addStatement("state.ensureCapacity(size)")
            .build();
    }

    private MethodSpec estimatedStateBytesForPartitioning() {
        return MethodSpec.methodBuilder("estimatedStateBytesForPartitioning")
            .addAnnotation(Override.class)
            .addModifiers(Modifier.PUBLIC)
            .returns(TypeName.LONG)
            .addStatement("return $T.estimatedStateBytesForPartitioning(state)", declarationType)
            .build();
    }

    private MethodSpec supportsPartitionCodec() {
        return MethodSpec.methodBuilder("supportsPartitionCodec")
            .addAnnotation(Override.class)
            .addModifiers(Modifier.PUBLIC)
            .returns(TypeName.BOOLEAN)
            .addStatement("return true")
            .build();
    }

    /**
     * The declaration's static {@code readPartition} when it has one, the state's otherwise: the pair of the
     * partitioned state's {@code writePartition}.
     */
    private MethodSpec readPartition() {
        MethodSpec.Builder builder = MethodSpec.methodBuilder("readPartition")
            .addAnnotation(Override.class)
            .addModifiers(Modifier.PUBLIC)
            .addParameter(STREAM_INPUT, "in")
            .addParameter(TypeName.INT, "partition")
            .addParameter(CIRCUIT_BREAKER, "breaker")
            .addException(ClassName.get("java.io", "IOException"))
            .returns(PARTITIONED_STATE);
        if (hasReadPartition) {
            builder.addStatement("return $T.readPartition(in, partition, breaker)", declarationType);
        } else {
            builder.addStatement("return state.readPartition(in, partition, breaker)");
        }
        return builder.build();
    }

    private MethodSpec combinePartition() {
        MethodSpec.Builder builder = MethodSpec.methodBuilder("combinePartition")
            .addAnnotation(Override.class)
            .addModifiers(Modifier.PUBLIC)
            .addParameter(PARTITIONED_STATE, "source")
            .addParameter(TypeName.INT, "partition")
            .addParameter(TypeName.BOOLEAN, "appendOnly")
            .addParameter(ArrayTypeName.of(TypeName.INT), "dstIds")
            .addParameter(TypeName.INT, "length");
        if (hasCombinePartition) {
            builder.addStatement("$T.combinePartition(state, source, partition, appendOnly, dstIds, length)", declarationType);
            return builder.build();
        }
        builder.beginControlFlow("if (length == 0)");
        builder.addStatement("return");
        builder.endControlFlow();
        final boolean primitive = aggState.declaredType().isPrimitive();
        if (primitive) {
            builder.addStatement("$T values = state.partitionValues(source, partition)", ArrayTypeName.of(aggState.declaredType()));
        } else {
            builder.addStatement("$T values = state.partitionValues(source, partition)", BYTES_REF_SEQUENCE);
            builder.addStatement("$T scratch = new $T()", BYTES_REF, BYTES_REF);
        }
        builder.addStatement("boolean[] seen = state.partitionSeen(source, partition)");
        builder.beginControlFlow("if (seen == null)");
        {
            builder.beginControlFlow("if (appendOnly)");
            builder.addStatement("state.appendPartition(values, dstIds[0], length)");
            builder.nextControlFlow("else");
            builder.beginControlFlow("for (int i = 0; i < length; i++)");
            if (useIntermediateForPartitions) {
                builder.addStatement("$T.combineIntermediate(state, dstIds[i], values.get(i, scratch))", declarationType);
            } else if (primitive) {
                builder.addStatement("$T.combine(state, dstIds[i], values[i])", declarationType);
            } else {
                builder.addStatement("$T.combine(state, dstIds[i], values.get(i, scratch))", declarationType);
            }
            builder.endControlFlow();
            builder.endControlFlow();
            builder.addStatement("return");
        }
        builder.endControlFlow();
        builder.beginControlFlow("for (int i = 0; i < length; i++)");
        builder.beginControlFlow("if (seen[i])");
        if (useIntermediateForPartitions) {
            builder.addStatement("$T.combineIntermediate(state, dstIds[i], values.get(i, scratch))", declarationType);
        } else if (primitive) {
            builder.addStatement("$T.combine(state, dstIds[i], values[i])", declarationType);
        } else {
            builder.addStatement("$T.combine(state, dstIds[i], values.get(i, scratch))", declarationType);
        }
        builder.endControlFlow();
        builder.endControlFlow();
        return builder.build();
    }

    private MethodSpec toStringMethod() {
        MethodSpec.Builder builder = MethodSpec.methodBuilder("toString");
        builder.addAnnotation(Override.class).addModifiers(Modifier.PUBLIC).returns(String.class);
        builder.addStatement("$T sb = new $T()", StringBuilder.class, StringBuilder.class);
        builder.addStatement("sb.append(getClass().getSimpleName()).append($S)", "[");
        builder.addStatement("sb.append($S).append(channels)", "channels=");
        builder.addStatement("sb.append($S)", "]");
        builder.addStatement("return sb.toString()");
        return builder.build();
    }

    private MethodSpec close() {
        MethodSpec.Builder builder = MethodSpec.methodBuilder("close");
        builder.addAnnotation(Override.class).addModifiers(Modifier.PUBLIC);
        builder.addStatement("state.close()");
        return builder.build();
    }
}
