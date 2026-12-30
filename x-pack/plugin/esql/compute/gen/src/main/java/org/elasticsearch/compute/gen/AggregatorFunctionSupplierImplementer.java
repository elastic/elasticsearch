/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.gen;

import com.squareup.javapoet.ClassName;
import com.squareup.javapoet.JavaFile;
import com.squareup.javapoet.MethodSpec;
import com.squareup.javapoet.TypeName;
import com.squareup.javapoet.TypeSpec;

import org.elasticsearch.compute.ann.Aggregator;
import org.elasticsearch.compute.ann.GroupingAggregator;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import javax.lang.model.element.ExecutableElement;
import javax.lang.model.element.Modifier;
import javax.lang.model.element.TypeElement;
import javax.lang.model.util.Elements;

import static org.elasticsearch.compute.gen.Methods.optionalStaticMethod;
import static org.elasticsearch.compute.gen.Methods.requireArgs;
import static org.elasticsearch.compute.gen.Methods.requireName;
import static org.elasticsearch.compute.gen.Methods.requireType;
import static org.elasticsearch.compute.gen.Types.AGGREGATOR_FUNCTION_SUPPLIER;
import static org.elasticsearch.compute.gen.Types.AGGREGATOR_MODE;
import static org.elasticsearch.compute.gen.Types.DRIVER_CONTEXT;
import static org.elasticsearch.compute.gen.Types.LIST_AGG_FUNC_DESC;
import static org.elasticsearch.compute.gen.Types.LIST_INTEGER;
import static org.elasticsearch.compute.gen.Types.STRING;
import static org.elasticsearch.compute.gen.Types.WARNING_SOURCE_LOCATION;

/**
 * Implements "AggregationFunctionSupplier" from a class annotated with both
 * {@link Aggregator} and {@link GroupingAggregator}.
 */
public class AggregatorFunctionSupplierImplementer {
    private final TypeElement declarationType;
    private final AggregatorImplementer aggregatorImplementer;
    private final GroupingAggregatorImplementer groupingAggregatorImplementer;
    private final boolean hasWarnings;
    private final List<Parameter> createParameters;
    private final ClassName implementation;

    public AggregatorFunctionSupplierImplementer(
        Elements elements,
        TypeElement declarationType,
        AggregatorImplementer aggregatorImplementer,
        GroupingAggregatorImplementer groupingAggregatorImplementer,
        boolean hasWarnings
    ) {
        this.declarationType = declarationType;
        this.aggregatorImplementer = aggregatorImplementer;
        this.groupingAggregatorImplementer = groupingAggregatorImplementer;
        this.hasWarnings = hasWarnings;

        Set<Parameter> createParameters = new LinkedHashSet<>();
        if (aggregatorImplementer != null) {
            createParameters.addAll(aggregatorImplementer.createParameters());
        }
        if (groupingAggregatorImplementer != null) {
            createParameters.addAll(groupingAggregatorImplementer.createParameters());
        }
        this.createParameters = new ArrayList<>(createParameters);

        this.implementation = ClassName.get(
            elements.getPackageOf(declarationType).toString(),
            (declarationType.getSimpleName() + "AggregatorFunctionSupplier").replace("AggregatorAggregator", "Aggregator")
        );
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
        builder.addJavadoc("{@link $T} implementation for {@link $T}.\n", AGGREGATOR_FUNCTION_SUPPLIER, declarationType);
        builder.addJavadoc("This class is generated. Edit {@code " + getClass().getSimpleName() + "} instead.");
        builder.addModifiers(Modifier.PUBLIC, Modifier.FINAL);
        builder.addSuperinterface(AGGREGATOR_FUNCTION_SUPPLIER);

        if (hasWarnings) {
            builder.addField(WARNING_SOURCE_LOCATION, "warningsSource");
        }
        createParameters.stream().forEach(p -> p.declareField(builder));
        builder.addMethod(ctor());
        builder.addMethod(nonGroupingIntermediateStateDesc());
        builder.addMethod(groupingIntermediateStateDesc());
        builder.addMethod(aggregator());
        builder.addMethod(groupingAggregator());
        if (groupingAggregatorImplementer != null && groupingAggregatorImplementer.boundedState()) {
            builder.addMethod(groupingAnswer("groupingFreezeEligible").build());
        }
        if (groupingAggregatorImplementer != null && groupingAggregatorImplementer.supportsPartitioning()) {
            builder.addMethod(groupingAnswer("groupingSupportsPartitioning").addParameter(AGGREGATOR_MODE, "mode").build());
        }
        builder.addMethod(describe());
        return builder.build();
    }

    /**
     * An answer the supplier gives for its grouping function without building one: emitted, as true, where the
     * generated function answers true itself.
     */
    private static MethodSpec.Builder groupingAnswer(String name) {
        return MethodSpec.methodBuilder(name)
            .addAnnotation(Override.class)
            .addModifiers(Modifier.PUBLIC)
            .returns(TypeName.BOOLEAN)
            .addStatement("return true");
    }

    private MethodSpec ctor() {
        MethodSpec.Builder builder = MethodSpec.constructorBuilder().addModifiers(Modifier.PUBLIC);
        if (hasWarnings) {
            builder.addParameter(WARNING_SOURCE_LOCATION, "warningsSource");
            builder.addStatement("this.warningsSource = warningsSource");
        }
        createParameters.stream().forEach(p -> p.buildCtor(builder));
        return builder.build();
    }

    private MethodSpec nonGroupingIntermediateStateDesc() {
        MethodSpec.Builder builder = MethodSpec.methodBuilder("nonGroupingIntermediateStateDesc");
        builder.addAnnotation(Override.class).addModifiers(Modifier.PUBLIC);
        builder.returns(LIST_AGG_FUNC_DESC);

        if (aggregatorImplementer == null) {
            builder.addStatement("throw new UnsupportedOperationException($S)", "non-grouping aggregator is not supported");
            return builder.build();
        }

        builder.addStatement("return $T.intermediateStateDesc()", aggregatorImplementer.implementation());

        return builder.build();
    }

    private MethodSpec groupingIntermediateStateDesc() {
        MethodSpec.Builder builder = MethodSpec.methodBuilder("groupingIntermediateStateDesc");
        builder.addAnnotation(Override.class).addModifiers(Modifier.PUBLIC);
        builder.returns(LIST_AGG_FUNC_DESC);

        builder.addStatement("return $T.intermediateStateDesc()", groupingAggregatorImplementer.implementation());

        return builder.build();
    }

    private MethodSpec aggregator() {
        MethodSpec.Builder builder = MethodSpec.methodBuilder("aggregator");
        builder.addAnnotation(Override.class).addModifiers(Modifier.PUBLIC);
        builder.addParameter(DRIVER_CONTEXT, "driverContext");
        builder.addParameter(LIST_INTEGER, "channels");

        if (aggregatorImplementer == null) {
            builder.returns(Types.AGGREGATOR_FUNCTION);
            builder.addStatement("throw new UnsupportedOperationException($S)", "non-grouping aggregator is not supported");
            return builder.build();
        }

        builder.returns(aggregatorImplementer.implementation());

        if (hasWarnings) {
            builder.addStatement("var warnings = driverContext.createWarnings(warningsSource)");
        }

        builder.addStatement(
            "return new $T($L)",
            aggregatorImplementer.implementation(),
            Stream.concat(
                Stream.concat(hasWarnings ? Stream.of("warnings") : Stream.of(), Stream.of("driverContext, channels")),
                aggregatorImplementer.createParameters().stream().map(Parameter::name)
            ).collect(Collectors.joining(", "))
        );

        return builder.build();
    }

    private MethodSpec groupingAggregator() {
        MethodSpec.Builder builder = MethodSpec.methodBuilder("groupingAggregator");
        builder.addAnnotation(Override.class).addModifiers(Modifier.PUBLIC);
        builder.addParameter(DRIVER_CONTEXT, "driverContext");
        builder.addParameter(LIST_INTEGER, "channels");
        builder.returns(groupingAggregatorImplementer.implementation());

        if (hasWarnings) {
            builder.addStatement("var warnings = driverContext.createWarnings(warningsSource)");
        }

        builder.addStatement(
            "return new $T($L)",
            groupingAggregatorImplementer.implementation(),
            Stream.concat(
                Stream.concat(hasWarnings ? Stream.of("warnings") : Stream.of(), Stream.of("channels, driverContext")),
                groupingAggregatorImplementer.createParameters().stream().map(Parameter::name)
            ).collect(Collectors.joining(", "))
        );
        return builder.build();
    }

    private MethodSpec describe() {
        MethodSpec.Builder builder = MethodSpec.methodBuilder("describe").returns(String.class);
        builder.addAnnotation(Override.class).addModifiers(Modifier.PUBLIC);

        Map<String, String> complexTypesMapping = Map.of(
            "BytesRef",
            "Byte",
            "ExponentialHistogram",
            "Exponential_histogram",
            "TDigest",
            "Tdigest"
        );

        ExecutableElement describe = optionalStaticMethod(declarationType, requireType(STRING), requireName("describe"), requireArgs());
        if (describe == null) {
            String name = declarationType.getSimpleName().toString();
            for (var entry : complexTypesMapping.entrySet()) {
                // The hack expects one word types so let's turn complex types into single words
                name = name.replace(entry.getKey(), entry.getValue());
            }
            String[] parts = name.split("(?=\\p{Upper})");
            if (false == parts[parts.length - 1].equals("Aggregator") || parts.length < 3) {
                throw new IllegalArgumentException("Can't generate description for " + declarationType.getSimpleName());
            }

            String operation = Arrays.stream(parts, 0, parts.length - 2)
                .map(s -> s.toLowerCase(Locale.ROOT))
                .collect(Collectors.joining("_"));
            String type = parts[parts.length - 2];

            builder.addStatement("return $S", operation + " of " + type.toLowerCase(Locale.ROOT) + "s");
        } else {
            builder.addStatement("return $T.$L()", declarationType, "describe");
        }
        return builder.build();
    }
}
