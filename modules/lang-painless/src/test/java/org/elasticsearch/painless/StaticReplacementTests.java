/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.painless;

import org.elasticsearch.painless.lookup.PainlessLookup;
import org.elasticsearch.painless.lookup.PainlessLookupBuilder;
import org.elasticsearch.painless.lookup.PainlessMethod;
import org.elasticsearch.painless.spi.annotation.NoImportAnnotation;
import org.elasticsearch.test.ESTestCase;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/** Tests the rules for replacing a static method with a method of an augmentation class. */
public class StaticReplacementTests extends ESTestCase {

    public static class Target {
        public static int twice(int value) {
            return value * 2;
        }

        public int instanceTwice(int value) {
            return value * 2;
        }
    }

    public static class Replacement {
        public static int twice(int value) {
            return Target.twice(value);
        }

        public static int instanceTwice(int value) {
            return value * 2;
        }
    }

    public static class WrongReturnType {
        public static long twice(int value) {
            return value * 2L;
        }
    }

    public static class NotStatic {
        public int twice(int value) {
            return value * 2;
        }
    }

    /** An augmentation that adds an instance method: the receiver is its first parameter. */
    public static class Augmentation {
        public static int added(Target target, int value) {
            return value + 1;
        }
    }

    private static PainlessLookup lookupWith(Class<?> augmentedClass, String methodName, Class<?> returnType, Class<?>... parameters) {
        ClassLoader classLoader = StaticReplacementTests.class.getClassLoader();
        PainlessLookupBuilder builder = new PainlessLookupBuilder();
        builder.addPainlessClass(classLoader, "int", Map.of(NoImportAnnotation.class, NoImportAnnotation.INSTANCE));
        builder.addPainlessClass(classLoader, "long", Map.of(NoImportAnnotation.class, NoImportAnnotation.INSTANCE));
        builder.addPainlessClass(classLoader, Target.class.getName(), Map.of());
        builder.addPainlessMethod(
            classLoader,
            Target.class,
            augmentedClass,
            methodName,
            returnType,
            List.of(parameters),
            Map.of(),
            new HashMap<>()
        );
        return builder.build(new HashMap<>(), new HashMap<>());
    }

    public void testReplacesAStaticMethod() {
        PainlessLookup lookup = lookupWith(Replacement.class, "twice", int.class, int.class);

        PainlessMethod replaced = lookup.lookupPainlessMethod(Target.class, true, "twice", 1);

        assertThat(replaced, notNullValue());
        assertThat(replaced.javaMethod().getDeclaringClass(), equalTo(Replacement.class));
        assertThat(replaced.targetClass(), equalTo(Target.class));
        assertThat(lookup.lookupPainlessMethod(Target.class, false, "twice", 1), nullValue());
    }

    public void testAugmentationAddsAnInstanceMethod() {
        PainlessLookup lookup = lookupWith(Augmentation.class, "added", int.class, int.class);

        assertThat(lookup.lookupPainlessMethod(Target.class, false, "added", 1), notNullValue());
        assertThat(lookup.lookupPainlessMethod(Target.class, true, "added", 1), nullValue());
    }

    public void testInstanceMethodIsNotReplaced() {
        // The line is read as an augmentation, which needs a receiver parameter that Replacement.instanceTwice does not have.
        var e = expectThrows(IllegalArgumentException.class, () -> lookupWith(Replacement.class, "instanceTwice", int.class, int.class));
        assertThat(e.getMessage(), containsString("reflection object not found"));
    }

    public void testReplacementWithDifferentReturnTypeIsRejected() {
        var e = expectThrows(IllegalArgumentException.class, () -> lookupWith(WrongReturnType.class, "twice", int.class, int.class));
        assertThat(e.getMessage(), containsString("replaces a static method"));
    }

    public void testNonStaticReplacementIsRejected() {
        var e = expectThrows(IllegalArgumentException.class, () -> lookupWith(NotStatic.class, "twice", int.class, int.class));
        assertThat(e.getMessage(), containsString("must be static"));
    }
}
