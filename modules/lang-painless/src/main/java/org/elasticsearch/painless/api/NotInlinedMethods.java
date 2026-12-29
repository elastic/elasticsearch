/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.painless.api;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.text.AttributedCharacterIterator;
import java.text.AttributedString;
import java.text.Bidi;
import java.text.Format;
import java.text.MessageFormat;
import java.time.DayOfWeek;
import java.time.temporal.WeekFields;
import java.util.BitSet;
import java.util.Calendar;
import java.util.Collection;
import java.util.Collections;
import java.util.HexFormat;
import java.util.IllformedLocaleException;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.Vector;
import java.util.regex.Pattern;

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

    /** Replaces {@link Character#getName(int)}. */
    public static String getName(int codePoint) {
        return Character.getName(codePoint);
    }

    /** Replaces {@link Character#toChars(int, char[], int)}. */
    public static int toChars(int codePoint, char[] destination, int destinationIndex) {
        return Character.toChars(codePoint, destination, destinationIndex);
    }

    /** Replaces {@link Integer#toBinaryString(int)}. */
    public static String toBinaryString(int value) {
        return Integer.toBinaryString(value);
    }

    /** Replaces {@link Integer#toHexString(int)}. */
    public static String toHexString(int value) {
        return Integer.toHexString(value);
    }

    /** Replaces {@link Integer#toOctalString(int)}. */
    public static String toOctalString(int value) {
        return Integer.toOctalString(value);
    }

    /** Replaces {@link Integer#toString(int, int)}. */
    public static String toString(int value, int radix) {
        return Integer.toString(value, radix);
    }

    /** Replaces {@link Integer#toUnsignedString(int)}. */
    public static String toUnsignedString(int value) {
        return Integer.toUnsignedString(value);
    }

    /** Replaces {@link Integer#toUnsignedString(int, int)}. */
    public static String toUnsignedString(int value, int radix) {
        return Integer.toUnsignedString(value, radix);
    }

    /** Replaces {@link Long#toBinaryString(long)}. */
    public static String toBinaryString(long value) {
        return Long.toBinaryString(value);
    }

    /** Replaces {@link Long#toHexString(long)}. */
    public static String toHexString(long value) {
        return Long.toHexString(value);
    }

    /** Replaces {@link Long#toOctalString(long)}. */
    public static String toOctalString(long value) {
        return Long.toOctalString(value);
    }

    /** Replaces {@link Long#toString(long, int)}. */
    public static String toString(long value, int radix) {
        return Long.toString(value, radix);
    }

    /** Replaces {@link Long#toUnsignedString(long)}. */
    public static String toUnsignedString(long value) {
        return Long.toUnsignedString(value);
    }

    /** Replaces {@link Long#toUnsignedString(long, int)}. */
    public static String toUnsignedString(long value, int radix) {
        return Long.toUnsignedString(value, radix);
    }

    /** Replaces {@link String#copyValueOf(char[], int, int)}. */
    public static String copyValueOf(char[] data, int offset, int count) {
        return String.copyValueOf(data, offset, count);
    }

    /** Replaces {@link String#getChars(int, int, char[], int)}. */
    public static void getChars(String receiver, int sourceBegin, int sourceEnd, char[] destination, int destinationBegin) {
        receiver.getChars(sourceBegin, sourceEnd, destination, destinationBegin);
    }

    /** Replaces {@link String#substring(int)}. */
    public static String substring(String receiver, int begin) {
        return receiver.substring(begin);
    }

    /** Replaces {@link String#substring(int, int)}. */
    public static String substring(String receiver, int begin, int end) {
        return receiver.substring(begin, end);
    }

    /** Replaces {@link StringBuffer#append(CharSequence, int, int)}. */
    public static StringBuffer append(StringBuffer receiver, CharSequence source, int start, int end) {
        return receiver.append(source, start, end);
    }

    /** Replaces {@link StringBuffer#append(Object)}. */
    public static StringBuffer append(StringBuffer receiver, Object value) {
        return receiver.append(value);
    }

    /** Replaces {@link StringBuffer#delete(int, int)}. */
    public static StringBuffer delete(StringBuffer receiver, int start, int end) {
        return receiver.delete(start, end);
    }

    /** Replaces {@link StringBuffer#deleteCharAt(int)}. */
    public static StringBuffer deleteCharAt(StringBuffer receiver, int index) {
        return receiver.deleteCharAt(index);
    }

    /** Replaces {@link StringBuffer#getChars(int, int, char[], int)}. */
    public static void getChars(StringBuffer receiver, int sourceBegin, int sourceEnd, char[] destination, int destinationBegin) {
        receiver.getChars(sourceBegin, sourceEnd, destination, destinationBegin);
    }

    /** Replaces {@link StringBuffer#insert(int, Object)}. */
    public static StringBuffer insert(StringBuffer receiver, int offset, Object value) {
        return receiver.insert(offset, value);
    }

    /** Replaces {@link StringBuffer#replace(int, int, String)}. */
    public static StringBuffer replace(StringBuffer receiver, int start, int end, String replacement) {
        return receiver.replace(start, end, replacement);
    }

    /** Replaces {@link StringBuffer#setCharAt(int, char)}. */
    public static void setCharAt(StringBuffer receiver, int index, char value) {
        receiver.setCharAt(index, value);
    }

    /** Replaces {@link StringBuffer#setLength(int)}. */
    public static void setLength(StringBuffer receiver, int length) {
        receiver.setLength(length);
    }

    /** Replaces {@link StringBuffer#substring(int)}. */
    public static String substring(StringBuffer receiver, int begin) {
        return receiver.substring(begin);
    }

    /** Replaces {@link StringBuffer#substring(int, int)}. */
    public static String substring(StringBuffer receiver, int begin, int end) {
        return receiver.substring(begin, end);
    }

    /** Replaces {@link StringBuilder#append(CharSequence, int, int)}. */
    public static StringBuilder append(StringBuilder receiver, CharSequence source, int start, int end) {
        return receiver.append(source, start, end);
    }

    /** Replaces {@link StringBuilder#append(Object)}. */
    public static StringBuilder append(StringBuilder receiver, Object value) {
        return receiver.append(value);
    }

    /** Replaces {@link StringBuilder#delete(int, int)}. */
    public static StringBuilder delete(StringBuilder receiver, int start, int end) {
        return receiver.delete(start, end);
    }

    /** Replaces {@link StringBuilder#deleteCharAt(int)}. */
    public static StringBuilder deleteCharAt(StringBuilder receiver, int index) {
        return receiver.deleteCharAt(index);
    }

    /** Replaces {@link StringBuilder#getChars(int, int, char[], int)}. */
    public static void getChars(StringBuilder receiver, int sourceBegin, int sourceEnd, char[] destination, int destinationBegin) {
        receiver.getChars(sourceBegin, sourceEnd, destination, destinationBegin);
    }

    /** Replaces {@link StringBuilder#insert(int, Object)}. */
    public static StringBuilder insert(StringBuilder receiver, int offset, Object value) {
        return receiver.insert(offset, value);
    }

    /** Replaces {@link StringBuilder#replace(int, int, String)}. */
    public static StringBuilder replace(StringBuilder receiver, int start, int end, String replacement) {
        return receiver.replace(start, end, replacement);
    }

    /** Replaces {@link StringBuilder#setCharAt(int, char)}. */
    public static void setCharAt(StringBuilder receiver, int index, char value) {
        receiver.setCharAt(index, value);
    }

    /** Replaces {@link StringBuilder#setLength(int)}. */
    public static void setLength(StringBuilder receiver, int length) {
        receiver.setLength(length);
    }

    /** Replaces {@link StringBuilder#substring(int)}. */
    public static String substring(StringBuilder receiver, int begin) {
        return receiver.substring(begin);
    }

    /** Replaces {@link StringBuilder#substring(int, int)}. */
    public static String substring(StringBuilder receiver, int begin, int end) {
        return receiver.substring(begin, end);
    }

    /** Replaces {@link Appendable#append(CharSequence, int, int)}. */
    public static Appendable append(Appendable receiver, CharSequence source, int start, int end) throws IOException {
        return receiver.append(source, start, end);
    }

    /** Replaces {@link BigDecimal#pow(int)}. */
    public static BigDecimal pow(BigDecimal receiver, int exponent) {
        return receiver.pow(exponent);
    }

    /** Replaces {@link BigInteger#clearBit(int)}. */
    public static BigInteger clearBit(BigInteger receiver, int bit) {
        return receiver.clearBit(bit);
    }

    /** Replaces {@link BigInteger#flipBit(int)}. */
    public static BigInteger flipBit(BigInteger receiver, int bit) {
        return receiver.flipBit(bit);
    }

    /** Replaces {@link BigInteger#setBit(int)}. */
    public static BigInteger setBit(BigInteger receiver, int bit) {
        return receiver.setBit(bit);
    }

    /** Replaces {@link BigInteger#shiftLeft(int)}. */
    public static BigInteger shiftLeft(BigInteger receiver, int count) {
        return receiver.shiftLeft(count);
    }

    /** Replaces {@link BigInteger#shiftRight(int)}. */
    public static BigInteger shiftRight(BigInteger receiver, int count) {
        return receiver.shiftRight(count);
    }

    /** Replaces {@link BigInteger#toString(int)}. */
    public static String toString(BigInteger receiver, int radix) {
        return receiver.toString(radix);
    }

    /** Replaces {@link Bidi#reorderVisually(byte[], int, Object[], int, int)}. */
    public static void reorderVisually(byte[] levels, int levelStart, Object[] objects, int objectStart, int count) {
        Bidi.reorderVisually(levels, levelStart, objects, objectStart, count);
    }

    /** Replaces {@link MessageFormat#setFormat(int, Format)}. */
    public static void setFormat(MessageFormat receiver, int formatElementIndex, Format newFormat) {
        receiver.setFormat(formatElementIndex, newFormat);
    }

    /** Replaces {@link AttributedString#addAttribute(AttributedCharacterIterator.Attribute, Object, int, int)}. */
    public static void addAttribute(
        AttributedString receiver,
        AttributedCharacterIterator.Attribute attribute,
        Object value,
        int beginIndex,
        int endIndex
    ) {
        receiver.addAttribute(attribute, value, beginIndex, endIndex);
    }

    /** Replaces {@link AttributedString#addAttributes(Map, int, int)}. */
    public static void addAttributes(
        AttributedString receiver,
        Map<? extends AttributedCharacterIterator.Attribute, ?> attributes,
        int beginIndex,
        int endIndex
    ) {
        receiver.addAttributes(attributes, beginIndex, endIndex);
    }

    /** Replaces {@link WeekFields#of(DayOfWeek, int)}. */
    public static WeekFields of(DayOfWeek firstDayOfWeek, int minimalDaysInFirstWeek) {
        return WeekFields.of(firstDayOfWeek, minimalDaysInFirstWeek);
    }

    /** Replaces {@link BitSet#clear(int)}. */
    public static void clear(BitSet receiver, int bit) {
        receiver.clear(bit);
    }

    /** Replaces {@link BitSet#clear(int, int)}. */
    public static void clear(BitSet receiver, int from, int to) {
        receiver.clear(from, to);
    }

    /** Replaces {@link BitSet#flip(int)}. */
    public static void flip(BitSet receiver, int bit) {
        receiver.flip(bit);
    }

    /** Replaces {@link BitSet#flip(int, int)}. */
    public static void flip(BitSet receiver, int from, int to) {
        receiver.flip(from, to);
    }

    /** Replaces {@link BitSet#set(int)}. */
    public static void set(BitSet receiver, int bit) {
        receiver.set(bit);
    }

    /** Replaces {@link BitSet#set(int, int)}. */
    public static void set(BitSet receiver, int from, int to) {
        receiver.set(from, to);
    }

    /** Replaces {@link BitSet#set(int, int, boolean)}. */
    public static void set(BitSet receiver, int from, int to, boolean value) {
        receiver.set(from, to, value);
    }

    /** Replaces {@link Calendar#set(int, int)}. */
    public static void set(Calendar receiver, int field, int value) {
        receiver.set(field, value);
    }

    /** Replaces {@link Calendar#clear(int)}. */
    public static void clear(Calendar receiver, int field) {
        receiver.clear(field);
    }

    /** Replaces {@link Calendar.Builder#set(int, int)}. */
    public static Calendar.Builder set(Calendar.Builder receiver, int field, int value) {
        return receiver.set(field, value);
    }

    /** Replaces {@link HexFormat#formatHex(byte[], int, int)}. */
    public static String formatHex(HexFormat receiver, byte[] bytes, int fromIndex, int toIndex) {
        return receiver.formatHex(bytes, fromIndex, toIndex);
    }

    /** Replaces {@link HexFormat#parseHex(CharSequence, int, int)}. */
    public static byte[] parseHex(HexFormat receiver, CharSequence string, int fromIndex, int toIndex) {
        return receiver.parseHex(string, fromIndex, toIndex);
    }

    /** Replaces {@link Vector#insertElementAt(Object, int)}. */
    public static void insertElementAt(Vector<Object> receiver, Object element, int index) {
        receiver.insertElementAt(element, index);
    }

    /** Replaces {@link Vector#removeElementAt(int)}. */
    public static void removeElementAt(Vector<Object> receiver, int index) {
        receiver.removeElementAt(index);
    }

    /** Replaces {@link Vector#setElementAt(Object, int)}. */
    public static void setElementAt(Vector<Object> receiver, Object element, int index) {
        receiver.setElementAt(element, index);
    }

    /** Replaces {@link Collections#swap(List, int, int)}. */
    public static void swap(List<?> list, int i, int j) {
        Collections.swap(list, i, j);
    }

    /** Replaces {@link Collections#rotate(List, int)}. */
    public static void rotate(List<?> list, int distance) {
        Collections.rotate(list, distance);
    }

    /** Replaces {@link Augmentation#split(Pattern, int, CharSequence, int)}. */
    public static String[] split(Pattern receiver, int limitFactor, CharSequence input, int limit) {
        return Augmentation.split(receiver, limitFactor, input, limit);
    }

    /** Replaces {@link System#arraycopy(Object, int, Object, int, int)}. */
    public static void arraycopy(Object source, int sourcePosition, Object destination, int destinationPosition, int length) {
        System.arraycopy(source, sourcePosition, destination, destinationPosition, length);
    }
}
