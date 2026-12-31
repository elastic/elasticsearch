/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.painless.spi;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Constructor represents the equivalent of a Java constructor available as a whitelisted class
 * constructor within Painless. Constructors for Painless classes may be accessed exactly as
 * constructors for Java classes are using the 'new' keyword. Painless classes may have multiple
 * constructors as long as they comply with arity overloading described for {@link WhitelistClass}.
 */
public final class WhitelistConstructor {

    /** Information about where this constructor was whitelisted from. */
    public final String origin;

    /**
     * A {@link List} of {@link String}s that are the Painless type names for the parameters of the
     * constructor which can be used to look up the Java constructor through reflection.
     */
    public final List<String> canonicalTypeNameParameters;

    /** The {@link Map} of annotations for this constructor. */
    public final Map<Class<?>, Object> painlessAnnotations;

    /**
     * The fully qualified Java name of the class that declares the static method that replaces this constructor, or
     * {@code null} if the constructor is not replaced.
     */
    public final String replacementCanonicalClassName;

    /** The name of the static method that replaces this constructor, or {@code null} if the constructor is not replaced. */
    public final String replacementMethodName;

    /** Constructor of an allowlisted constructor that is not replaced. All values must be not {@code null}. */
    public WhitelistConstructor(String origin, List<String> canonicalTypeNameParameters, List<Object> painlessAnnotations) {
        this(origin, canonicalTypeNameParameters, painlessAnnotations, null, null);
    }

    /**
     * Constructor of an allowlisted constructor that is replaced by a static method. The method takes the parameters of the
     * constructor and returns the constructed class. The replacement values must both be {@code null} or both not {@code null}.
     * All other values must be not {@code null}.
     */
    public WhitelistConstructor(
        String origin,
        List<String> canonicalTypeNameParameters,
        List<Object> painlessAnnotations,
        String replacementCanonicalClassName,
        String replacementMethodName
    ) {
        this.origin = Objects.requireNonNull(origin);
        this.canonicalTypeNameParameters = List.copyOf(canonicalTypeNameParameters);

        this.painlessAnnotations = painlessAnnotations.stream()
            .collect(Collectors.toUnmodifiableMap(Object::getClass, Function.identity()));

        if ((replacementCanonicalClassName == null) != (replacementMethodName == null)) {
            throw new IllegalArgumentException("a constructor replacement needs both a class name and a method name [" + origin + "]");
        }
        this.replacementCanonicalClassName = replacementCanonicalClassName;
        this.replacementMethodName = replacementMethodName;
    }
}
