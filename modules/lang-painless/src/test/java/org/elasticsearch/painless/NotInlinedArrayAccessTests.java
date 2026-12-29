/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.painless;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandleInfo;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Array;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

public class NotInlinedArrayAccessTests extends ScriptTestCase {

    private static final String STORE = "INVOKESTATIC org/elasticsearch/painless/NotInlinedArrayAccess.store (";

    private static final List<String> ARRAY_STORE_INSTRUCTIONS = List.of(
        "BASTORE",
        "CASTORE",
        "SASTORE",
        "IASTORE",
        "LASTORE",
        "FASTORE",
        "DASTORE",
        "AASTORE"
    );

    private record Case(String source, String descriptor) {}

    public void testBraceStoreCallsTheMethodForTheElementType() {
        String object = "Ljava/lang/Object;";
        for (Case c : List.of(
            new Case("boolean[] a = new boolean[1]; a[0] = true;", "[ZIZ"),
            new Case("byte[] a = new byte[1]; a[0] = (byte)1;", "[BIB"),
            new Case("short[] a = new short[1]; a[0] = (short)1;", "[SIS"),
            new Case("char[] a = new char[1]; a[0] = (char)1;", "[CIC"),
            new Case("int[] a = new int[1]; a[0] = 1;", "[III"),
            new Case("long[] a = new long[1]; a[0] = 1L;", "[JIJ"),
            new Case("float[] a = new float[1]; a[0] = 1.0f;", "[FIF"),
            new Case("double[] a = new double[1]; a[0] = 1.0;", "[DID"),
            new Case("String[] a = new String[1]; a[0] = 'x';", "[" + object + "I" + object),
            new Case("def[] a = new def[1]; a[0] = 1;", "[" + object + "I" + object),
            new Case("int[][] a = new int[1][1]; a[0] = new int[1];", "[" + object + "I" + object)
        )) {
            String bytecode = Debugger.toString(c.source());

            assertThat(c.source(), bytecode, containsString(STORE + c.descriptor() + ")V"));
            for (String instruction : ARRAY_STORE_INSTRUCTIONS) {
                assertThat(c.source(), bytecode, not(containsString(instruction)));
            }
        }
    }

    public void testCompoundAssignmentAndIncrementStoreThroughTheMethod() {
        String source = "int[] a = new int[1]; a[0] += 2; a[0]++; return a[0];";

        assertThat(exec(source), equalTo(3));
        assertThat(Debugger.toString(source).split(java.util.regex.Pattern.quote(STORE), -1).length - 1, equalTo(2));
    }

    public void testArrayInitializerStoresDirectly() {
        String bytecode = Debugger.toString("int[] a = new int[] {1, 2}; return a[0];");

        assertThat(bytecode, containsString("IASTORE"));
        assertThat(bytecode, not(containsString("NotInlinedArrayAccess")));
    }

    public void testDefStoresIntoAnArray() {
        assertThat(exec("def a = new int[2]; a[1] = 5; return a[1];"), equalTo(5));
        assertThat(exec("def a = new String[2]; a[1] = 'x'; return a[1];"), equalTo("x"));
    }

    public void testDefStoreHandleCallsTheMethodOfThisClass() {
        for (Class<?> arrayClass : List.of(int[].class, double[].class, Object[].class)) {
            MethodHandleInfo store = MethodHandles.lookup().revealDirect(Def.lookupArrayStore(arrayClass));

            assertThat(arrayClass.getName(), store.getDeclaringClass(), equalTo(NotInlinedArrayAccess.class));
        }
    }

    public void testExceptionsOfTheArrayStoreAreNotChanged() {
        expectScriptThrows(ArrayIndexOutOfBoundsException.class, () -> exec("int[] a = new int[1]; a[1] = 1;"));
        expectScriptThrows(ArrayIndexOutOfBoundsException.class, () -> exec("def a = new int[1]; a[-2] = 1;"));
    }

    public void testStoreHandleHasTheTypeOfTheArrayElementSetter() throws Throwable {
        for (Object[] c : new Object[][] {
            { new boolean[1], true },
            { new byte[1], (byte) 1 },
            { new short[1], (short) 1 },
            { new char[1], (char) 1 },
            { new int[1], 1 },
            { new long[1], 1L },
            { new float[1], 1.0f },
            { new double[1], 1.0 },
            { new String[1], "x" },
            { new int[1][1], new int[1] } }) {
            Object array = c[0];
            Class<?> arrayClass = array.getClass();

            MethodHandle store = Def.lookupArrayStore(arrayClass);

            assertThat(arrayClass.getName(), store.type(), equalTo(MethodHandles.arrayElementSetter(arrayClass).type()));
            store.invokeWithArguments(array, 0, c[1]);
            assertThat(arrayClass.getName(), Array.get(array, 0), equalTo(c[1]));
        }
    }
}
