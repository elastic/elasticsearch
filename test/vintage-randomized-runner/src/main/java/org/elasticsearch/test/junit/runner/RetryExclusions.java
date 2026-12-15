/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.test.junit.runner;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * The tests that passed in the previous attempt of a build that CI is retrying, which the retry does not run again.
 * <p>
 * The smart retry of the build ({@code InternalTestRerunPlugin}) used to exclude them with one Gradle test filter pattern each. Gradle
 * matches every test it finds against every pattern, with a regular expression, so with the tens of thousands of tests of a large
 * failed suite a retry spent far longer filtering than running. Instead it writes them to a file, one {@code Class#test name} per line,
 * with the names Gradle reports, and names the file in the {@value #EXCLUDED_TESTS_PROPERTY} system property. {@link ESRandomizedRunner}
 * looks its suite up here, once per suite.
 * <p>
 * A test that is not listed, or not run by {@link ESRandomizedRunner}, runs again: a retry may run more than it has to, never less.
 */
final class RetryExclusions {

    static final String EXCLUDED_TESTS_PROPERTY = "tests.smartRetry.excludedTests";

    private static final RetryExclusions NONE = new RetryExclusions(Map.of());

    /** Read when the first runner asks, before any suite of the JVM is initialized. */
    private static final class FromSystemProperty {
        private static final RetryExclusions INSTANCE = read(System.getProperty(EXCLUDED_TESTS_PROPERTY));
    }

    private final Map<String, Set<String>> testNamesByClass;

    private RetryExclusions(Map<String, Set<String>> testNamesByClass) {
        this.testNamesByClass = testNamesByClass;
    }

    /** The exclusions in the file the {@value #EXCLUDED_TESTS_PROPERTY} system property names, none if it is not set. */
    static RetryExclusions fromSystemProperty() {
        return FromSystemProperty.INSTANCE;
    }

    /**
     * Reads the file, none if {@code path} is {@code null}. A file that the build named but that cannot be read fails every suite, as it
     * is a bug of the build that running everything again would hide.
     */
    static RetryExclusions read(String path) {
        if (path == null) {
            return NONE;
        }
        try {
            return parse(Files.readAllLines(Path.of(path), StandardCharsets.UTF_8));
        } catch (IOException e) {
            throw new UncheckedIOException("cannot read the tests to exclude from a retry, [" + EXCLUDED_TESTS_PROPERTY + "]", e);
        }
    }

    /** Parses {@code Class#test name} lines. The class name ends at the first {@code #}; lines that name no test are ignored. */
    static RetryExclusions parse(List<String> lines) {
        Map<String, Set<String>> testNamesByClass = new HashMap<>();
        for (String line : lines) {
            int separator = line.indexOf('#');
            if (separator <= 0 || separator == line.length() - 1) {
                continue;
            }
            testNamesByClass.computeIfAbsent(line.substring(0, separator), k -> new HashSet<>()).add(line.substring(separator + 1));
        }
        return new RetryExclusions(testNamesByClass);
    }

    /** The names, as Gradle reports them, of the tests of the class that passed before the retry. */
    Set<String> forClass(String className) {
        return testNamesByClass.getOrDefault(className, Set.of());
    }
}
