/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.test.junit.runner;

import com.carrotsearch.randomizedtesting.JUnit3MethodProvider;
import com.carrotsearch.randomizedtesting.LifecycleScope;
import com.carrotsearch.randomizedtesting.RandomizedTest;
import com.carrotsearch.randomizedtesting.annotations.TestMethodProviders;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.empty;

@TestMethodProviders({ JUnit3MethodProvider.class })
public class RetryExclusionsTests extends RandomizedTest {

    public void testTestsAreGroupedByClass() {
        RetryExclusions exclusions = RetryExclusions.parse(
            List.of("org.acme.FooTests#testOne", "org.acme.FooTests#testTwo {p=a}", "org.acme.BarTests#testOne")
        );

        assertThat(exclusions.forClass("org.acme.FooTests"), containsInAnyOrder("testOne", "testTwo {p=a}"));
        assertThat(exclusions.forClass("org.acme.BarTests"), containsInAnyOrder("testOne"));
        assertThat(exclusions.forClass("org.acme.OtherTests"), empty());
    }

    /** Only the first {@code #} ends the class name: a parameter may hold one. */
    public void testParametersMayHoldTheSeparator() {
        RetryExclusions exclusions = RetryExclusions.parse(List.of("org.acme.FooTests#test {yaml=a/b#c}"));

        assertThat(exclusions.forClass("org.acme.FooTests"), containsInAnyOrder("test {yaml=a/b#c}"));
    }

    /** A line that names no test excludes nothing, so whatever it was meant to exclude runs again. */
    public void testLinesThatNameNoTestAreIgnored() {
        RetryExclusions exclusions = RetryExclusions.parse(List.of("", "org.acme.FooTests", "#testOne", "org.acme.FooTests#"));

        assertThat(exclusions.forClass("org.acme.FooTests"), empty());
        assertThat(exclusions.forClass(""), empty());
    }

    public void testReadsTheFile() throws Exception {
        Path file = newTempDir(LifecycleScope.TEST).resolve("excluded-tests.txt");
        Files.write(file, List.of("org.acme.FooTests#testOne", "org.acme.FooTests#testTwo {p=é}"), StandardCharsets.UTF_8);

        RetryExclusions exclusions = RetryExclusions.read(file.toString());

        assertThat(exclusions.forClass("org.acme.FooTests"), containsInAnyOrder("testOne", "testTwo {p=é}"));
    }

    public void testNoFileExcludesNothing() {
        assertThat(RetryExclusions.read(null).forClass("org.acme.FooTests"), empty());
    }
}
