/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.painless.lookup;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodType;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public record PainlessConstructor(
    Constructor<?> javaConstructor,
    List<Class<?>> typeParameters,
    MethodHandle methodHandle,
    MethodType methodType,
    Map<Class<?>, Object> annotations,
    // Resolved @allocates estimator, or null. Derived (like methodHandle) — excluded from equals/hashCode.
    Method allocationEstimator,
    // The static method that scripts call in place of the constructor, or null if they call the constructor.
    Method replacement
) {

    public PainlessConstructor(
        Constructor<?> javaConstructor,
        List<Class<?>> typeParameters,
        MethodHandle methodHandle,
        MethodType methodType,
        Map<Class<?>, Object> annotations,
        Method allocationEstimator,
        Method replacement
    ) {
        this.replacement = replacement;
        this.javaConstructor = javaConstructor;
        this.typeParameters = List.copyOf(typeParameters);
        this.methodHandle = methodHandle;
        this.methodType = methodType;
        this.annotations = Map.copyOf(annotations);
        this.allocationEstimator = allocationEstimator;
    }

    /** Returns this constructor's annotation of the given type, or {@code null}. */
    public <T> T annotation(Class<T> type) {
        return type.cast(annotations.get(type));
    }

    @Override
    public boolean equals(Object object) {
        if (this == object) {
            return true;
        }

        if (object == null || getClass() != object.getClass()) {
            return false;
        }

        PainlessConstructor that = (PainlessConstructor) object;
        return Objects.equals(javaConstructor, that.javaConstructor)
            && Objects.equals(typeParameters, that.typeParameters)
            && Objects.equals(methodType, that.methodType)
            && Objects.equals(annotations, that.annotations)
            && Objects.equals(replacement, that.replacement);
    }

    @Override
    public int hashCode() {
        return Objects.hash(javaConstructor, typeParameters, methodType, annotations, replacement);
    }
}
