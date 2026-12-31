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
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.util.Map;

/**
 * Stores into arrays at an index that a script computes.
 *
 * <p>The code that Painless generates for a script, and {@link Def}, call these methods instead of using the array store
 * instruction. Each method behaves like that instruction for its element type, including the exceptions it throws.
 *
 * <p>{@code SystemJvmOptions} tells the JVM not to inline any method of this class.
 */
public final class NotInlinedArrayAccess {

    private static final Map<Class<?>, MethodHandle> STORE_HANDLES;

    static {
        MethodHandles.Lookup lookup = MethodHandles.lookup();
        try {
            STORE_HANDLES = Map.of(
                boolean.class,
                lookup.findStatic(NotInlinedArrayAccess.class, "store", storeType(boolean[].class, boolean.class)),
                byte.class,
                lookup.findStatic(NotInlinedArrayAccess.class, "store", storeType(byte[].class, byte.class)),
                short.class,
                lookup.findStatic(NotInlinedArrayAccess.class, "store", storeType(short[].class, short.class)),
                char.class,
                lookup.findStatic(NotInlinedArrayAccess.class, "store", storeType(char[].class, char.class)),
                int.class,
                lookup.findStatic(NotInlinedArrayAccess.class, "store", storeType(int[].class, int.class)),
                long.class,
                lookup.findStatic(NotInlinedArrayAccess.class, "store", storeType(long[].class, long.class)),
                float.class,
                lookup.findStatic(NotInlinedArrayAccess.class, "store", storeType(float[].class, float.class)),
                double.class,
                lookup.findStatic(NotInlinedArrayAccess.class, "store", storeType(double[].class, double.class)),
                Object.class,
                lookup.findStatic(NotInlinedArrayAccess.class, "store", storeType(Object[].class, Object.class))
            );
        } catch (ReflectiveOperationException e) {
            throw new AssertionError(e);
        }
    }

    private NotInlinedArrayAccess() {}

    private static MethodType storeType(Class<?> arrayType, Class<?> elementType) {
        return MethodType.methodType(void.class, arrayType, int.class, elementType);
    }

    /**
     * Returns a handle that stores into arrays of the given type.
     *
     * @param arrayType an array class
     * @return a handle of type {@code (arrayType, int, elementType)void}; its arguments are the array, the index and the value
     */
    static MethodHandle storeHandle(Class<?> arrayType) {
        Class<?> elementType = arrayType.getComponentType();
        MethodHandle store = STORE_HANDLES.get(elementType.isPrimitive() ? elementType : Object.class);
        return store.asType(storeType(arrayType, elementType));
    }

    public static void store(boolean[] array, int index, boolean value) {
        array[index] = value;
    }

    public static void store(byte[] array, int index, byte value) {
        array[index] = value;
    }

    public static void store(short[] array, int index, short value) {
        array[index] = value;
    }

    public static void store(char[] array, int index, char value) {
        array[index] = value;
    }

    public static void store(int[] array, int index, int value) {
        array[index] = value;
    }

    public static void store(long[] array, int index, long value) {
        array[index] = value;
    }

    public static void store(float[] array, int index, float value) {
        array[index] = value;
    }

    public static void store(double[] array, int index, double value) {
        array[index] = value;
    }

    /** Stores into an array of any reference type. */
    public static void store(Object[] array, int index, Object value) {
        array[index] = value;
    }
}
