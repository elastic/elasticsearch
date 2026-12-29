/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.painless.api;

import java.math.BigInteger;
import java.text.Bidi;
import java.util.Collection;
import java.util.IllformedLocaleException;
import java.util.List;
import java.util.ListIterator;

/**
 * An augmentation class whose methods replace allowlisted methods.
 *
 * <p>A method that replaces a static method has its name, parameter types and return type, and calls it.
 * A method that replaces an instance method takes the receiver as its first parameter, followed by the parameters of
 * the method it replaces, and calls it. A method that replaces a constructor takes the parameters of the constructor, returns
 * the constructed object, and is named in the allowlist. Each method replaces exactly one allowlisted method or constructor.
 *
 * <p>{@code SystemJvmOptions} tells the JVM not to inline any method of this class.
 */
public final class NotInlinedMethods {

    private NotInlinedMethods() {}

    /**
     * Replaces {@link Byte#toString(byte)}. The code that Painless generates for a string concatenation calls it for a
     * {@code byte} operand.
     */
    public static String toString(byte value) {
        return Byte.toString(value);
    }

    /**
     * Replaces {@link Short#toString(short)}. The code that Painless generates for a string concatenation calls it for a
     * {@code short} operand.
     */
    public static String toString(short value) {
        return Short.toString(value);
    }

    /**
     * Replaces {@link Integer#toString(int)}. The code that Painless generates for a string concatenation calls it for an
     * {@code int} operand.
     */
    public static String toString(int value) {
        return Integer.toString(value);
    }

    /**
     * Replaces {@link Long#toString(long)}. The code that Painless generates for a string concatenation calls it for a
     * {@code long} operand.
     */
    public static String toString(long value) {
        return Long.toString(value);
    }

    /** Replaces {@link BigInteger#BigInteger(String, int)}. */
    public static BigInteger newBigInteger(String value, int radix) {
        return new BigInteger(value, radix);
    }

    /** Replaces {@link Bidi#Bidi(char[], int, byte[], int, int, int)}. */
    public static Bidi newBidi(char[] text, int textStart, byte[] embeddings, int embStart, int paragraphLength, int flags) {
        return new Bidi(text, textStart, embeddings, embStart, paragraphLength, flags);
    }

    /** Replaces {@link IllformedLocaleException#IllformedLocaleException(String, int)}. */
    public static IllformedLocaleException newIllformedLocaleException(String message, int errorIndex) {
        return new IllformedLocaleException(message, errorIndex);
    }

    /** Replaces {@link List#set(int, Object)}. */
    public static Object set(List<Object> receiver, int index, Object element) {
        return receiver.set(index, element);
    }

    /** Replaces {@link List#add(int, Object)}. */
    public static void add(List<Object> receiver, int index, Object element) {
        receiver.add(index, element);
    }

    /** Replaces {@link List#addAll(int, Collection)}. */
    public static boolean addAll(List<Object> receiver, int index, Collection<Object> source) {
        return receiver.addAll(index, source);
    }

    /** Replaces {@link List#remove(int)}. */
    public static Object remove(List<Object> receiver, int index) {
        return receiver.remove(index);
    }

    /** Replaces {@link List#subList(int, int)}. */
    public static List<Object> subList(List<Object> receiver, int from, int to) {
        return receiver.subList(from, to);
    }

    /** Replaces {@link List#listIterator(int)}. */
    public static ListIterator<Object> listIterator(List<Object> receiver, int index) {
        return receiver.listIterator(index);
    }

    /** Replaces {@link System#arraycopy(Object, int, Object, int, int)}. */
    public static void arraycopy(Object source, int sourcePosition, Object destination, int destinationPosition, int length) {
        System.arraycopy(source, sourcePosition, destination, destinationPosition, length);
    }
}
