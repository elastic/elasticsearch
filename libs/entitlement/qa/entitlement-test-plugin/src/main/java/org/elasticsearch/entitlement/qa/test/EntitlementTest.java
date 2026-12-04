/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.entitlement.qa.test;

import org.elasticsearch.entitlement.bridge.NotEntitledException;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
public @interface EntitlementTest {
    enum ExpectedAccess {
        PLUGINS,
        ES_MODULES_ONLY,
        SERVER_ONLY,
        ALWAYS_DENIED,
        ALWAYS_ALLOWED
    }

    ExpectedAccess expectedAccess();

    Class<? extends Exception> expectedExceptionIfDenied() default NotEntitledException.class;

    /**
     * When a denied entitlement strategy returns a non-null default value instead of throwing,
     * this specifies the expected string representation of that default value as a single-element
     * array. Test methods using this must return the actual result (any type); the infrastructure
     * converts it via {@code toString()}. The test infrastructure will verify the returned value
     * matches the element when running in a denied context.
     * An empty array (the default) means no default value check is performed.
     * Mutually exclusive with {@link #isExpectedDefaultNull()} and {@link #isExpectedNoOp()}.
     */
    String[] expectedDefaultIfDenied() default {};

    /**
     * When set, the test infrastructure will verify that the actual result type matches this class.
     * This disambiguates cases where different types produce the same {@code toString()} output
     * (e.g. empty {@link java.util.List} and empty {@link java.util.Set} both produce {@code "[]"}).
     * Only meaningful when {@link #expectedDefaultIfDenied()} is also set.
     * {@code void.class} (the default) means no type check is performed.
     */
    Class<?> expectedDefaultType() default void.class;

    /**
     * When a denied entitlement strategy returns {@code null} instead of throwing,
     * set this to {@code true}. The test infrastructure will verify that the result
     * is actually {@code null} when running in a denied context.
     * Mutually exclusive with {@link #expectedDefaultIfDenied()} and {@link #isExpectedNoOp()}.
     */
    boolean isExpectedDefaultNull() default false;

    /**
     * When a denied entitlement strategy silently returns early (no-op) instead of throwing,
     * set this to {@code true}. The test method must return {@code boolean} indicating whether
     * the call actually changed state ({@code true}) or was effectively a no-op ({@code false}).
     * The test infrastructure asserts the state changed when allowed and did not change when denied.
     * Mutually exclusive with {@link #expectedDefaultIfDenied()} and {@link #isExpectedDefaultNull()}.
     */
    boolean isExpectedNoOp() default false;

    /**
     * Set this to {@code true} when the result depends on which of several entitlements is granted.
     * The suites that share one allowed policy then leave the test out, and a suite with its own
     * policy must say, for each such test, whether it expects it to be allowed.
     * The suites that grant nothing still run the test.
     */
    boolean testedWithOwnPolicy() default false;

    int fromJavaVersion() default -1;
}
