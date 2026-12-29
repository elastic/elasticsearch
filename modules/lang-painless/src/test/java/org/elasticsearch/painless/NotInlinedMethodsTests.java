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
import org.elasticsearch.painless.lookup.PainlessConstructor;
import org.elasticsearch.painless.lookup.PainlessLookup;
import org.elasticsearch.painless.lookup.PainlessLookupBuilder;
import org.elasticsearch.painless.lookup.PainlessMethod;
import org.elasticsearch.painless.spi.PainlessTestScript;

import java.lang.invoke.MethodHandleInfo;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Method;
import java.math.BigInteger;
import java.text.Bidi;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IllformedLocaleException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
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

    public void testConstructorsAreReplaced() {
        PainlessLookup lookup = lookup();

        assertThat(lookup.lookupPainlessConstructor(BigInteger.class, 2).replacement().getName(), equalTo("newBigInteger"));
        assertThat(lookup.lookupPainlessConstructor(Bidi.class, 6).replacement().getName(), equalTo("newBidi"));
        assertThat(
            lookup.lookupPainlessConstructor(IllformedLocaleException.class, 2).replacement().getName(),
            equalTo("newIllformedLocaleException")
        );
    }

    public void testScriptCreatesObjectsThroughReplacedConstructors() {
        assertEquals(new BigInteger("ff", 16), exec("return new BigInteger('ff', 16);"));
        assertEquals(255, exec("BigInteger b = new BigInteger('ff', 16); return b.intValue();"));
        assertEquals(3, exec("return new IllformedLocaleException('bad', 3).getErrorIndex();"));
        assertEquals(
            true,
            exec("char[] text = new char[] {(char) 97, (char) 98}; return new Bidi(text, 0, null, 0, 2, 0).isLeftToRight();")
        );
        assertEquals(255, exec("def b = new BigInteger('ff', 16); return b.intValue();"));
    }

    public void testNewCallsTheReplacementInsteadOfTheConstructor() {
        String bytecode = Debugger.toString("return new BigInteger('ff', 16);");

        assertThat(bytecode, containsString("INVOKESTATIC org/elasticsearch/painless/api/NotInlinedMethods.newBigInteger ("));
        assertThat(bytecode, not(containsString("NEW java/math/BigInteger")));
        assertThat(bytecode, not(containsString("INVOKESPECIAL java/math/BigInteger.<init>")));
    }

    public void testConstructorReferenceCallsTheReplacement() {
        assertEquals(
            new BigInteger("ff", 16),
            exec("Map m = new HashMap(); m.put('k', 'ff'); m.merge('k', 16, BigInteger::new); return m.get('k');")
        );
    }

    public void testReplacedConstructorKeepsItsExceptions() {
        expectScriptThrows(NumberFormatException.class, () -> exec("return new BigInteger('xyz', 16);"));
    }

    public void testIntegralToStringMethodsAreReplaced() {
        PainlessLookup lookup = lookup();

        for (Class<?> clazz : List.of(Byte.class, Short.class, Integer.class, Long.class)) {
            PainlessMethod replaced = lookup.lookupPainlessMethod(clazz, true, "toString", 1);
            assertThat(clazz.getName(), replaced.javaMethod().getDeclaringClass(), equalTo(NotInlinedMethods.class));
        }
    }

    public void testScriptCallsReplacedToString() {
        assertEquals("-2147483648", exec("return Integer.toString(Integer.MIN_VALUE);"));
        assertEquals("-9223372036854775808", exec("return Long.toString(Long.MIN_VALUE);"));
        assertEquals("-128", exec("return Byte.toString((byte) -128);"));
        assertEquals("32767", exec("return Short.toString((short) 32767);"));
    }

    public void testStringConcatenationConvertsIntegralOperandsThroughTheReplacedMethods() {
        for (String type : List.of("byte", "short", "int", "long")) {
            String source = type + " x = 1; return 'a' + x + 'b';";
            String bytecode = Debugger.toString(source);

            assertThat(source, bytecode, containsString("INVOKESTATIC org/elasticsearch/painless/api/NotInlinedMethods.toString ("));
            assertThat(source, bytecode, containsString("INVOKEDYNAMIC concat(Ljava/lang/String;Ljava/lang/String;Ljava/lang/String;)"));
            assertEquals(source, "a1b", exec(source));
        }
    }

    public void testStringConcatenationOfOtherOperandsIsNotConverted() {
        for (String declaration : List.of(
            "char x = (char) 1;",
            "boolean x = true;",
            "float x = 1.0f;",
            "double x = 1.0;",
            "String x = 's';"
        )) {
            String bytecode = Debugger.toString(declaration + " return 'a' + x;");

            assertThat(declaration, bytecode, not(containsString("NotInlinedMethods.toString")));
        }
    }

    public void testStringConcatenationConvertsIntegralOperandsWhenAllocationIsTracked() {
        CompilerSettings settings = new CompilerSettings();
        settings.setMaxAllocationBytes(1024 * 1024L);

        String bytecode = Debugger.toString(
            PainlessTestScript.class,
            "int x = 1; long y = 2; return 'a' + x + y;",
            settings,
            PAINLESS_BASE_WHITELIST
        );

        assertThat(bytecode, containsString("$allocBytes"));
        assertThat(
            bytecode,
            containsString("INVOKESTATIC org/elasticsearch/painless/api/NotInlinedMethods.toString (I)Ljava/lang/String;")
        );
        assertThat(
            bytecode,
            containsString("INVOKESTATIC org/elasticsearch/painless/api/NotInlinedMethods.toString (J)Ljava/lang/String;")
        );
    }

    public void testStringConcatenationResults() {
        assertEquals("-2147483648:-9223372036854775808", exec("return Integer.MIN_VALUE + ':' + Long.MIN_VALUE;"));
        assertEquals("ab1", exec("String s = 'ab'; s += 1; return s;"));
        assertEquals("1x2", exec("int a = 1; long b = 2; return a + 'x' + b;"));
        assertEquals("3", exec("return '' + (1 + 2);"));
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
            for (PainlessConstructor constructor : lookup.lookupPainlessClass(clazz).constructors.values()) {
                if (constructor.replacement() != null && constructor.replacement().getDeclaringClass() == NotInlinedMethods.class) {
                    replacements.add(constructor.replacement());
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
