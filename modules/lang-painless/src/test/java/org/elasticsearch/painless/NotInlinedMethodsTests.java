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

import java.lang.invoke.MethodHandleInfo;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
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

    public void testListMethodsAreReplaced() {
        PainlessLookup lookup = lookup();

        for (Map.Entry<String, Integer> method : Map.of("set", 2, "add", 2, "addAll", 2, "remove", 1, "subList", 2, "listIterator", 1)
            .entrySet()) {
            PainlessMethod replaced = lookup.lookupPainlessMethod(List.class, false, method.getKey(), method.getValue());
            assertThat(method.getKey(), replaced.javaMethod().getDeclaringClass(), equalTo(NotInlinedMethods.class));
        }
    }

    public void testScriptCallsReplacedListMethods() {
        assertEquals(List.of(1, 9, 3), exec("List l = new ArrayList(); l.add(1); l.add(2); l.add(3); l.set(1, 9); return l;"));
        assertEquals(List.of(1, 5, 2), exec("List l = new ArrayList(); l.add(1); l.add(2); l.add(1, 5); return l;"));
        assertEquals(List.of(1, 7, 8, 2), exec("List l = new ArrayList(); l.add(1); l.add(2); l.addAll(1, [7, 8]); return l;"));
        assertEquals(List.of(1, 3), exec("List l = new ArrayList(); l.add(1); l.add(2); l.add(3); l.remove(1); return l;"));
        assertEquals(List.of(2, 3), exec("List l = new ArrayList(); l.add(1); l.add(2); l.add(3); return l.subList(1, 3);"));
        assertEquals(3, exec("List l = new ArrayList(); l.add(1); l.add(2); l.add(3); return l.listIterator(2).next();"));
    }

    public void testListStoreThroughBracketsCallsReplacedSet() {
        assertEquals(List.of(1, 9), exec("List l = new ArrayList(); l.add(1); l.add(2); l[1] = 9; return l;"));
        assertEquals(List.of(1, 9), exec("def l = new ArrayList(); l.add(1); l.add(2); l[1] = 9; return l;"));
        assertEquals(List.of(1, 9), exec("def l = new ArrayList(); l.add(1); l.add(2); l.1 = 9; return l;"));
        assertEquals(List.of(1, 9), exec("def l = new ArrayList(); l.add(1); l.add(2); l.set(1, 9); return l;"));
    }

    public void testDefListStoreHandlesCallTheReplacedSet() {
        MethodHandleInfo store = MethodHandles.lookup().revealDirect(Def.lookupArrayStore(ArrayList.class));

        assertThat(store.getDeclaringClass(), equalTo(NotInlinedMethods.class));
        assertThat(store.getName(), equalTo("set"));
    }

    public void testListMethodsKeepTheirExceptions() {
        expectScriptThrows(IndexOutOfBoundsException.class, () -> exec("List l = new ArrayList(); l.set(0, 1);"));
        expectScriptThrows(IndexOutOfBoundsException.class, () -> exec("def l = new ArrayList(); l[3] = 1;"));
        expectScriptThrows(IndexOutOfBoundsException.class, () -> exec("List l = new ArrayList(); l.remove(2);"));
    }

    public void testEveryMethodReplacesOneAllowlistedMethod() {
        PainlessLookup lookup = lookup();
        Map<Method, Integer> staticReplacements = new HashMap<>();
        Set<Method> replacements = new HashSet<>();
        for (Class<?> clazz : lookup.getClasses()) {
            for (PainlessMethod method : lookup.lookupPainlessClass(clazz).staticMethods.values()) {
                if (method.javaMethod().getDeclaringClass() == NotInlinedMethods.class) {
                    staticReplacements.merge(method.javaMethod(), 1, Integer::sum);
                    replacements.add(method.javaMethod());
                }
            }
            // Instance methods are copied into the subclasses of the class that allowlists them.
            for (PainlessMethod method : lookup.lookupPainlessClass(clazz).methods.values()) {
                if (method.javaMethod().getDeclaringClass() == NotInlinedMethods.class) {
                    replacements.add(method.javaMethod());
                }
            }
        }

        Set<Method> declared = Arrays.stream(NotInlinedMethods.class.getMethods())
            .filter(method -> method.getDeclaringClass() == NotInlinedMethods.class)
            .collect(Collectors.toSet());
        assertThat(replacements, equalTo(declared));
        staticReplacements.forEach((method, count) -> assertThat(method.getName(), count, equalTo(1)));
    }
}
