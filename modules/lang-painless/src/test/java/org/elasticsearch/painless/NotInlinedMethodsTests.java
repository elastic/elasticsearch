/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.painless;

import org.elasticsearch.painless.api.NotInlinedMethods;
import org.elasticsearch.painless.lookup.PainlessLookup;
import org.elasticsearch.painless.lookup.PainlessLookupBuilder;
import org.elasticsearch.painless.lookup.PainlessMethod;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class NotInlinedMethodsTests extends ScriptTestCase {

    private static PainlessLookup lookup() {
        return PainlessLookupBuilder.buildFromWhitelists(PAINLESS_BASE_WHITELIST, new HashMap<>(), new HashMap<>());
    }

    public void testSystemArraycopyIsReplaced() {
        PainlessLookup lookup = lookup();

        PainlessMethod method = lookup.lookupPainlessMethod(System.class, true, "arraycopy", 5);

        assertThat(method.javaMethod().getDeclaringClass(), equalTo(NotInlinedMethods.class));
        assertThat(lookup.lookupPainlessMethod(System.class, false, "arraycopy", 5), nullValue());
    }

    public void testScriptCallsReplacedArraycopy() {
        Object copied = exec("int[] a = new int[] {1, 2, 3, 4}; int[] b = new int[4]; System.arraycopy(a, 0, b, 1, 3); return b;");

        assertArrayEquals(new int[] { 0, 1, 2, 3 }, (int[]) copied);
    }

    public void testEveryMethodReplacesOneAllowlistedMethod() {
        PainlessLookup lookup = lookup();
        Map<Method, Integer> replacements = new HashMap<>();
        for (Class<?> clazz : lookup.getClasses()) {
            for (PainlessMethod method : lookup.lookupPainlessClass(clazz).staticMethods.values()) {
                if (method.javaMethod().getDeclaringClass() == NotInlinedMethods.class) {
                    replacements.merge(method.javaMethod(), 1, Integer::sum);
                }
            }
        }

        Set<Method> declared = Arrays.stream(NotInlinedMethods.class.getMethods())
            .filter(method -> method.getDeclaringClass() == NotInlinedMethods.class)
            .collect(Collectors.toSet());
        assertThat(replacements.keySet(), equalTo(declared));
        replacements.forEach((method, count) -> assertThat(method.getName(), count, equalTo(1)));
    }
}
