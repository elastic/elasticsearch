/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.painless;

import org.elasticsearch.painless.lookup.PainlessConstructor;
import org.elasticsearch.painless.lookup.PainlessLookup;
import org.elasticsearch.painless.lookup.PainlessLookupBuilder;
import org.elasticsearch.painless.spi.Whitelist;
import org.elasticsearch.painless.spi.WhitelistClass;
import org.elasticsearch.painless.spi.WhitelistConstructor;
import org.elasticsearch.painless.spi.annotation.NoImportAnnotation;
import org.elasticsearch.test.ESTestCase;

import java.util.HashMap;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/** Tests the rules for replacing a constructor with a static method of another class. */
public class ConstructorReplacementTests extends ESTestCase {

    public static class Target {
        public Target(int value) {}
    }

    public static class Replacement {
        public static Target newTarget(int value) {
            return new Target(value);
        }

        public static Object wrongReturnType(int value) {
            return new Target(value);
        }

        public Target notStatic(int value) {
            return new Target(value);
        }

        public static Target wrongParameters(long value) {
            return new Target((int) value);
        }
    }

    private static PainlessLookup lookupWith(String replacementClassName, String replacementMethodName) {
        WhitelistConstructor constructor = new WhitelistConstructor(
            "test",
            List.of("int"),
            List.of(),
            replacementClassName,
            replacementMethodName
        );
        WhitelistClass[] classes = {
            new WhitelistClass("test", "int", List.of(), List.of(), List.of(), List.of(NoImportAnnotation.INSTANCE)),
            new WhitelistClass("test", Target.class.getName(), List.of(constructor), List.of(), List.of(), List.of()) };
        Whitelist whitelist = new Whitelist(
            ConstructorReplacementTests.class.getClassLoader(),
            List.of(classes),
            List.of(),
            List.of(),
            List.of()
        );
        return PainlessLookupBuilder.buildFromWhitelists(List.of(whitelist), new HashMap<>(), new HashMap<>());
    }

    public void testReplacesAConstructor() {
        PainlessLookup lookup = lookupWith(Replacement.class.getName(), "newTarget");

        PainlessConstructor replaced = lookup.lookupPainlessConstructor(Target.class, 1);

        assertThat(replaced, notNullValue());
        assertThat(replaced.replacement().getDeclaringClass(), equalTo(Replacement.class));
        assertThat(replaced.replacement().getName(), equalTo("newTarget"));
    }

    public void testConstructorWithoutReplacementIsCalledDirectly() {
        PainlessLookup lookup = lookupWith(null, null);

        assertThat(lookup.lookupPainlessConstructor(Target.class, 1).replacement(), nullValue());
    }

    public void testMissingReplacementClassIsRejected() {
        var e = expectThrows(IllegalArgumentException.class, () -> lookupWith("org.example.Missing", "newTarget"));
        assertThat(e.getCause().getMessage(), containsString("org.example.Missing"));
    }

    public void testMissingReplacementMethodIsRejected() {
        var e = expectThrows(IllegalArgumentException.class, () -> lookupWith(Replacement.class.getName(), "missing"));
        assertThat(e.getCause().getMessage(), containsString("not found in class"));
    }

    public void testReplacementWithDifferentParametersIsRejected() {
        var e = expectThrows(IllegalArgumentException.class, () -> lookupWith(Replacement.class.getName(), "wrongParameters"));
        assertThat(e.getCause().getMessage(), containsString("not found in class"));
    }

    public void testReplacementWithDifferentReturnTypeIsRejected() {
        var e = expectThrows(IllegalArgumentException.class, () -> lookupWith(Replacement.class.getName(), "wrongReturnType"));
        assertThat(e.getCause().getMessage(), containsString("must be static and return"));
    }

    public void testNonStaticReplacementIsRejected() {
        var e = expectThrows(IllegalArgumentException.class, () -> lookupWith(Replacement.class.getName(), "notStatic"));
        assertThat(e.getCause().getMessage(), containsString("must be static and return"));
    }
}
