/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.elasticsearch.common.xcontent.XContentElasticsearchExtension;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.simdjson.JsonDocumentHandler;
import org.elasticsearch.simdjson.Utf8Value;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.ZonedDateTime;
import java.util.Base64;
import java.util.Collection;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Walks a document held as a {@code Map}, as an ingest pipeline leaves it, into an {@link EscfDocumentHandler}, with the
 * events that the walk of the document's JSON reports. It is the third producer of those events next to the two parsers
 * of bytes, and exists so that such a document does not have to be serialized only to be parsed again.
 *
 * <p>The row is meant to be the one that serializing the map with an {@code XContentBuilder} and walking the bytes
 * builds, so a value is reported as what its serialized form is parsed as, not as what it is:
 * <ul>
 *   <li>a {@code String}, a {@code Boolean}, {@code null}, a {@code Map} with {@code String} keys and a {@code List}
 *       are themselves;</li>
 *   <li>an {@code Integer}, a {@code Long}, a {@code Short}, a {@code Byte} and a {@code BigInteger} are a whole number,
 *       which is an int or a long by its value, not by its class, and is kept as its digits when it is past a long;</li>
 *   <li>a finite {@code Double} is itself, and a finite {@code Float} is the double that its shortest rendering parses
 *       to, which is not the float widened;</li>
 *   <li>a {@code BigDecimal} of scale zero is spelled as a whole number and is one; any other is the double nearest to
 *       it together with its spelling, which may hold more digits than the double;</li>
 *   <li>a non-finite {@code Double} or {@code Float} is the string of its name, as JSON has no number for it;</li>
 *   <li>a {@code Date} and a {@code ZonedDateTime} are the string that the builder formats them as, and a
 *       {@code byte[]} is its Base64 encoding;</li>
 *   <li>a {@code Set} and an array are a list.</li>
 * </ul>
 * These are the types that {@code CollectionUtils#deepCopy} lets a document of an ingest pipeline hold, apart from
 * {@code Character}, which the builder does not write. The builder picks how to write a value by its exact class, so a
 * subclass of one of the classes above that can be extended is not walked either. Nor is a map with a key that has an
 * unpaired surrogate, which the parsers take in a string but not in the name of a field. Anything that is not walked
 * throws {@link UnsupportedValueException}, for the caller to serialize the map instead, which either writes the value
 * in a way that is not known here or fails as it always has.
 *
 * <p>The numbers that have no token are spelled as Java renders them, which is also how the builder writes them.
 *
 * <p>Nor is a map walked past the depth that the builder writes, which is also where a map that contains itself ends up,
 * so that neither is encoded and the walk of the latter ends.
 */
final class EscfMapWalker {

    /**
     * How deep the builder writes objects and arrays before it fails, the document itself being the first level. This is
     * the default of the JSON generator, which the builder does not change.
     */
    private static final int MAX_DEPTH = 1000;

    /** Thrown for a value, or the key of a map, that the walk does not report. The row is left partly written. */
    static final class UnsupportedValueException extends RuntimeException {
        UnsupportedValueException(String message) {
            // Expected, and caught by the one caller, which has no use for the stack trace.
            super(message, null, false, false);
        }
    }

    /** A number with a fraction next to how it is spelled once serialized. */
    private record SpelledDouble(double value, String spelling) {}

    private static final byte[] TRUE = "true".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] FALSE = "false".getBytes(StandardCharsets.US_ASCII);

    private final EscfDocumentHandler handler;
    /** Whether the handler passes the text of numbers on, in which case each needs its rendering. */
    private final boolean rawTextMode;
    /** How many objects and arrays the walk is inside of, the document included. */
    private int depth = 1;

    private EscfMapWalker(EscfDocumentHandler handler, boolean rawTextMode) {
        this.handler = handler;
        this.rawTextMode = rawTextMode;
    }

    /**
     * Reports {@code source} to {@code handler}.
     *
     * @param rawTextMode whether {@code handler} was created to pass the text of numbers on
     * @throws UnsupportedValueException if the map holds a value that is not walked
     * @throws org.elasticsearch.simdjson.JsonParsingException if the handler needs the text of a value to encode it
     */
    static void walk(Map<?, ?> source, EscfDocumentHandler handler, boolean rawTextMode) {
        new EscfMapWalker(handler, rawTextMode).members(source);
    }

    private void members(Map<?, ?> map) {
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            if (entry.getKey() instanceof String name) {
                if (hasUnpairedSurrogate(name)) {
                    // serialized as an escape, which no parser takes in the name of a field
                    throw new UnsupportedValueException("the name of a field has an unpaired surrogate");
                }
                field(name, entry.getValue());
            } else {
                throw new UnsupportedValueException("key [" + entry.getKey() + "] is not a string");
            }
        }
    }

    private static boolean hasUnpairedSurrogate(String name) {
        final int length = name.length();
        for (int i = 0; i < length; i++) {
            final char c = name.charAt(i);
            if (Character.isSurrogate(c)) {
                if (Character.isHighSurrogate(c) && i + 1 < length && Character.isLowSurrogate(name.charAt(i + 1))) {
                    i++;
                } else {
                    return true;
                }
            }
        }
        return false;
    }

    private void field(String name, @Nullable Object value) {
        if (value instanceof String s) {
            handler.rawStringField(name, utf8(s));
        } else if (value instanceof Integer i) {
            longField(name, i);
        } else if (value instanceof Long l) {
            longField(name, l);
        } else if (value instanceof Double d) {
            if (Double.isFinite(d)) {
                doubleField(name, d);
            } else {
                handler.rawStringField(name, utf8(d.toString()));
            }
        } else if (value instanceof Boolean b) {
            final byte[] text = b ? TRUE : FALSE;
            handler.booleanField(name, b, text, 0, text.length);
        } else if (value == null) {
            handler.nullField(name);
        } else if (value instanceof Map<?, ?> map) {
            descend();
            if (map.isEmpty()) {
                handler.emptyObject(name);
            } else {
                handler.startObject(name);
                members(map);
                handler.endObject();
            }
            depth--;
        } else if (isArray(value)) {
            descend();
            handler.startArray(name);
            elements(value);
            handler.endArray();
            depth--;
        } else {
            final Object parsed = asParsed(value);
            if (parsed instanceof SpelledDouble spelled) {
                final byte[] text = ascii(spelled.spelling);
                final double d = spelled.value;
                handler.doubleField(name, d, fitsFloat(d), text, 0, text.length);
            } else if (parsed instanceof BigInteger big) {
                final byte[] text = ascii(big.toString());
                handler.bigIntegerField(name, big, text, 0, text.length);
            } else {
                // a String, an Integer or a Long
                field(name, parsed);
            }
        }
    }

    private void element(@Nullable Object value) {
        if (value instanceof String s) {
            handler.rawArrayElemString(utf8(s));
        } else if (value instanceof Integer i) {
            handler.arrayElemLong(i, true);
        } else if (value instanceof Long l) {
            handler.arrayElemLong(l, fitsInt(l));
        } else if (value instanceof Double d) {
            doubleElement(d);
        } else if (value instanceof Boolean b) {
            handler.arrayElemBoolean(b);
        } else if (value == null) {
            handler.arrayElemNull();
        } else if (value instanceof Map<?, ?> map) {
            descend();
            handler.arrayElemStartObject();
            members(map);
            handler.arrayElemEndObject();
            depth--;
        } else if (isArray(value)) {
            descend();
            handler.arrayElemStartArray();
            elements(value);
            handler.arrayElemEndArray();
            depth--;
        } else {
            parsedElement(asParsed(value));
        }
    }

    /** Enters an object or an array, which the builder fails to write past {@link #MAX_DEPTH}. */
    private void descend() {
        if (++depth > MAX_DEPTH) {
            throw new UnsupportedValueException("nested deeper than [" + MAX_DEPTH + "]");
        }
    }

    /** Reports an element that is the result of {@link #asParsed}. */
    private void parsedElement(Object parsed) {
        if (parsed instanceof SpelledDouble spelled) {
            final byte[] text = ascii(spelled.spelling);
            handler.arrayElemDouble(spelled.value, fitsFloat(spelled.value), text, 0, text.length);
        } else if (parsed instanceof BigInteger big) {
            final byte[] text = ascii(big.toString());
            handler.arrayElemBigInteger(big, text, 0, text.length);
        } else {
            // a String, an Integer or a Long
            element(parsed);
        }
    }

    /** Whether {@code value} is serialized as an array. A {@code byte[]} is not, and a {@code char[]} is not serialized. */
    private static boolean isArray(Object value) {
        if (value instanceof List<?> || value instanceof Set<?> || value instanceof Object[]) {
            return true;
        }
        final Class<?> type = value.getClass();
        return type == int[].class
            || type == long[].class
            || type == double[].class
            || type == float[].class
            || type == short[].class
            || type == boolean[].class;
    }

    /** Reports the elements of a value that {@link #isArray}. */
    private void elements(Object array) {
        if (array instanceof Collection<?> collection) {
            for (Object element : collection) {
                element(element);
            }
        } else if (array instanceof Object[] objects) {
            for (Object element : objects) {
                element(element);
            }
        } else if (array instanceof int[] ints) {
            for (int i : ints) {
                handler.arrayElemLong(i, true);
            }
        } else if (array instanceof long[] longs) {
            for (long l : longs) {
                handler.arrayElemLong(l, fitsInt(l));
            }
        } else if (array instanceof double[] doubles) {
            for (double d : doubles) {
                doubleElement(d);
            }
        } else if (array instanceof float[] floats) {
            for (float f : floats) {
                parsedElement(asParsed((Object) f));
            }
        } else if (array instanceof short[] shorts) {
            for (short s : shorts) {
                handler.arrayElemLong(s, true);
            }
        } else if (array instanceof boolean[] booleans) {
            for (boolean b : booleans) {
                handler.arrayElemBoolean(b);
            }
        } else {
            throw new AssertionError("not an array [" + array.getClass() + "]");
        }
    }

    /**
     * What a value of one of the less common types is once it is serialized and parsed: a {@code String}, an
     * {@code Integer}, a {@code Long}, a {@code BigInteger} past a long, or a {@link SpelledDouble}.
     */
    private static Object asParsed(Object value) {
        final Class<?> type = value.getClass();
        if (type == Float.class) {
            final String spelling = value.toString();
            return Float.isFinite((Float) value) ? new SpelledDouble(Double.parseDouble(spelling), spelling) : spelling;
        }
        if (type == Short.class || type == Byte.class) {
            return ((Number) value).intValue();
        }
        if (type == BigInteger.class) {
            return wholeNumber((BigInteger) value);
        }
        if (type == BigDecimal.class) {
            final BigDecimal big = (BigDecimal) value;
            if (big.scale() == 0) {
                // spelled without a fraction or an exponent, which is parsed as a whole number
                return wholeNumber(big.unscaledValue());
            }
            final String spelling = big.toString();
            final double d = Double.parseDouble(spelling);
            if (Double.isFinite(d) == false) {
                throw new UnsupportedValueException("[" + spelling + "] is past a double");
            }
            return new SpelledDouble(d, spelling);
        }
        if (type == Date.class) {
            return XContentElasticsearchExtension.DEFAULT_FORMATTER.format(((Date) value).toInstant());
        }
        if (type == ZonedDateTime.class) {
            return XContentElasticsearchExtension.DEFAULT_FORMATTER.format((ZonedDateTime) value);
        }
        if (type == byte[].class) {
            return Base64.getEncoder().encodeToString((byte[]) value);
        }
        throw new UnsupportedValueException("a value of [" + type + "] is not walked");
    }

    private static Object wholeNumber(BigInteger big) {
        return big.bitLength() <= 63 ? (Object) big.longValue() : big;
    }

    private void longField(String name, long value) {
        if (rawTextMode) {
            final byte[] text = ascii(Long.toString(value));
            handler.longField(name, value, fitsInt(value), text, 0, text.length);
        } else {
            // the handler reads the text in raw text mode only
            handler.longField(name, value, fitsInt(value), null, 0, 0);
        }
    }

    private void doubleField(String name, double value) {
        if (rawTextMode) {
            final byte[] text = ascii(Double.toString(value));
            handler.doubleField(name, value, fitsFloat(value), text, 0, text.length);
        } else {
            handler.doubleField(name, value, fitsFloat(value));
        }
    }

    private void doubleElement(double value) {
        if (Double.isFinite(value)) {
            handler.arrayElemDouble(value, fitsFloat(value));
        } else {
            handler.rawArrayElemString(utf8(Double.toString(value)));
        }
    }

    /** As {@link JsonDocumentHandler#longField} defines it. */
    private static boolean fitsInt(long value) {
        return value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE;
    }

    /** As {@link JsonDocumentHandler#doubleField} defines it. */
    private static boolean fitsFloat(double value) {
        return (double) (float) value == value;
    }

    private static Utf8Value utf8(String value) {
        final byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        return Utf8Value.of(bytes, 0, bytes.length);
    }

    private static byte[] ascii(String value) {
        return value.getBytes(StandardCharsets.US_ASCII);
    }
}
