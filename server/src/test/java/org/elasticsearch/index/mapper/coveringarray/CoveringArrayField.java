/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.coveringarray;

import org.apache.lucene.document.InetAddressPoint;
import org.apache.lucene.sandbox.document.HalfFloatPoint;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.network.InetAddresses;
import org.elasticsearch.common.network.NetworkAddress;
import org.elasticsearch.core.Booleans;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.test.coveringarray.CoveringArray.Row;

import java.util.List;

import static org.elasticsearch.index.mapper.coveringarray.CoveringArrayParameters.ABSENT;

/**
 * The one field a row maps, and what several classes need to know about it: its name, the object it may sit in, its null_value, whether it
 * accepts arrays and how its values come back out of the index.
 */
record CoveringArrayField(Row row) {

    static final String FIELD = "field";
    static final String OBJECT = "obj";

    String type() {
        return row.get("type");
    }

    Object nullValue() {
        return switch (type()) {
            case "keyword" -> "nv";
            case "long" -> 7L;
            case "integer", "short", "byte" -> 7;
            case "double" -> 7.5d;
            case "float", "half_float" -> 7.5f;
            case "boolean" -> true;
            case "date" -> "2001-02-03T04:05:06.007Z";
            case "date_nanos" -> "2001-02-03T04:05:06.007008009Z";
            case "ip" -> "10.1.2.3";
            default -> throw new AssertionError("no null_value for " + type());
        };
    }

    boolean inObject() {
        return row.is("subobject_dynamic", "none") == false;
    }

    /** The field's full path, under the enclosing object when the row puts it in one. */
    String path() {
        return inObject() ? OBJECT + "." + FIELD : FIELD;
    }

    /**
     * The dynamic setting an unmapped sibling of the field resolves to: the enclosing object's when it sets one, else the root's. Strict
     * columnar ignores {@code dynamic: false} as if it were left out (ObjectMapper.TypeParser#ignoreDynamicFalse), so an object with it
     * takes the root's, and a root with it takes the default, true.
     */
    String siblingDynamic() {
        String object = row.get("subobject_dynamic");
        if (inObject() && object.equals(ABSENT) == false && object.equals("false") == false) {
            return object;
        }
        return row.is("root_dynamic", "false") ? "true" : row.get("root_dynamic");
    }

    /** The field parameter when set, else the index setting. */
    boolean multiValueAllowed() {
        return row.is("field.multi_value", ABSENT) ? row.is("index.multi_value", "true") : row.is("field.multi_value", "true");
    }

    /** Converts one scalar the way the field type canonicalises it on the way out of doc values. */
    Object canonical(Object value) {
        if (value == null) {
            return row.is("null_value", "set") ? canonical(nullValue()) : null;
        }
        return switch (type()) {
            case "long" -> value instanceof String s ? Long.parseLong(s) : ((Number) value).longValue();
            case "integer", "short", "byte" -> value instanceof String s ? Integer.parseInt(s) : ((Number) value).intValue();
            case "double" -> value instanceof String s ? Double.parseDouble(s) : ((Number) value).doubleValue();
            case "float" -> (double) (value instanceof String s ? Float.parseFloat(s) : ((Number) value).floatValue());
            case "half_float" -> (double) HalfFloatPoint.sortableShortToHalfFloat(
                HalfFloatPoint.halfFloatToSortableShort(value instanceof String s ? Float.parseFloat(s) : ((Number) value).floatValue())
            );
            case "boolean" -> value instanceof String s ? Booleans.parseBoolean(s) : value;
            case "date" -> DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.formatMillis(
                value instanceof Number n ? n.longValue() : DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.parseMillis((String) value)
            );
            case "date_nanos" -> DateFieldMapper.DEFAULT_DATE_TIME_NANOS_FORMATTER.formatNanos(
                value instanceof Number n
                    ? DateFieldMapper.Resolution.NANOSECONDS.convert(n.longValue())
                    : DateFieldMapper.DEFAULT_DATE_TIME_NANOS_FORMATTER.parseNanos((String) value)
            );
            case "ip" -> NetworkAddress.format(InetAddresses.forString((String) value));
            case "keyword", "text" -> value;
            default -> throw new AssertionError("no canonical form for " + type());
        };
    }

    /** One scalar as a block holds it, or null for a null that null_value does not replace. */
    Object blockScalar(Object value) {
        Object c = canonical(value);
        if (c == null) {
            return null;
        }
        return switch (type()) {
            case "keyword", "text" -> new BytesRef((String) c);
            case "long", "integer", "short", "byte", "double", "float", "half_float", "boolean" -> c;
            case "date" -> DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.parseMillis((String) c);
            case "date_nanos" -> DateFieldMapper.DEFAULT_DATE_TIME_NANOS_FORMATTER.parseNanos((String) c);
            case "ip" -> new BytesRef(InetAddressPoint.encode(InetAddresses.forString((String) c)));
            default -> throw new AssertionError(type());
        };
    }

    static void flatten(List<?> list, List<Object> into) {
        for (Object o : list) {
            if (o instanceof List<?> inner) {
                flatten(inner, into);
            } else {
                into.add(o);
            }
        }
    }
}
