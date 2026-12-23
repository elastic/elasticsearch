/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.coveringarray;

import org.apache.lucene.sandbox.document.HalfFloatPoint;
import org.elasticsearch.common.network.NetworkAddress;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.test.coveringarray.CoveringArray.Row;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.index.mapper.coveringarray.CoveringArrayField.FIELD;
import static org.elasticsearch.index.mapper.coveringarray.CoveringArrayField.OBJECT;
import static org.elasticsearch.index.mapper.coveringarray.CoveringArrayField.flatten;
import static org.elasticsearch.index.mapper.coveringarray.CoveringArrayParameters.ABSENT;
import static org.elasticsearch.index.mapper.coveringarray.CoveringArrayParameters.IGNORE_MALFORMED_TYPES;
import static org.elasticsearch.test.ESTestCase.between;
import static org.elasticsearch.test.ESTestCase.randomAlphaOfLength;
import static org.elasticsearch.test.ESTestCase.randomAlphanumericOfLength;
import static org.elasticsearch.test.ESTestCase.randomBoolean;
import static org.elasticsearch.test.ESTestCase.randomByte;
import static org.elasticsearch.test.ESTestCase.randomDoubleBetween;
import static org.elasticsearch.test.ESTestCase.randomFrom;
import static org.elasticsearch.test.ESTestCase.randomInt;
import static org.elasticsearch.test.ESTestCase.randomIp;
import static org.elasticsearch.test.ESTestCase.randomLong;
import static org.elasticsearch.test.ESTestCase.randomLongBetween;
import static org.elasticsearch.test.ESTestCase.randomShort;

/**
 * The documents every row sends: one per value shape, with random contents of the row's type, each with the outcome the row's index is
 * predicted to give it. {@link #generate} draws new random values on every call.
 */
final class CoveringArrayDocuments {

    static final String SIBLING = "sibling";
    /** An unmapped field holding an empty object, named apart from {@link #SIBLING} so that field's dynamic mapping never applies to it. */
    private static final String EMPTY_OBJECT_SIBLING = "empty_sibling";
    static final String TIMESTAMP = "@timestamp";
    /**
     * Documents get strictly increasing timestamps, as logs arrive, so the mode's index sort (timestamp descending) reverses them, and a
     * document's timestamp names it after a sort reorders them (CoveringArrayIndex#inDocIdOrder).
     */
    private static final long TIMESTAMP_BASE = 1_700_000_000_000L;

    private static final Set<String> NUMERIC_TYPES = Set.of("long", "integer", "short", "byte", "double", "float", "half_float");

    /** What the index does with a document, as predicted from the row. */
    enum Outcome {
        /** indexed; the field reads back */
        INDEXED,
        /**
         * indexed, but the field breaks the multi-value or nullability rule and is marked in _ignored. An array keeps its first value and
         * sends the others to the on_failure column; a missing or null value stores nothing
         */
        FIELD_IGNORED,
        /** the document is rejected at parse time */
        REJECTED
    }

    /**
     * One input document: the logical source keeps the field and its sibling at the top level, and the optional json form is the
     * document as sent when it differs from the logical form by more than the sub-object nesting (arrays of objects, dotted keys).
     */
    record Input(String shape, Map<String, Object> source, Outcome outcome, Map<String, Object> json) {
        Input(String shape, Map<String, Object> source, Outcome outcome) {
            this(shape, source, outcome, null);
        }
    }

    private final CoveringArrayField field;
    private final Row row;
    private final String type;

    CoveringArrayDocuments(CoveringArrayField field) {
        this.field = field;
        this.row = field.row();
        this.type = field.type();
    }

    /**
     * Every value shape, in the order {@link #generate()} sends them; the read oracles index them in this order. The parity class has a
     * test method per shape.
     */
    static final List<String> SHAPES = List.of(
        "absent",
        "null",
        "single",
        "single_element_array",
        "array",
        "array_duplicates",
        "array_with_null",
        "empty_array",
        "nested_array",
        "long_array",
        "edge",
        "malformed",
        "as_string",
        "empty_string",
        "object_array",
        "dotted_path",
        "unmapped_empty_object_sibling",
        // last, since a dynamically mapped sibling is required under nullability=false and would reject every later document
        "unmapped_sibling"
    );

    /** Every value shape that applies to the field's type, sharing three random values, each with a strictly increasing timestamp. */
    List<Input> generate() {
        List<Object> v = distinctValues();
        List<Input> docs = new ArrayList<>();
        for (String shape : SHAPES) {
            Input input = input(shape, v);
            if (input != null) {
                addTimestamp(input, docs.size());
                docs.add(input);
            }
        }
        return docs;
    }

    /** One document of the shape with new random values, or null when the row does not send the shape. */
    Input generate(String shape) {
        Input input = input(shape, distinctValues());
        if (input != null) {
            addTimestamp(input, 0);
        }
        return input;
    }

    /** The document of the shape built from the three values, or null when the shape does not apply to the field's type or place. */
    private Input input(String shape, List<Object> v) {
        // the siblings sit next to the field, so the dynamic setting they resolve to decides whether they are accepted
        Outcome siblingOutcome = field.siblingDynamic().equals("strict") ? Outcome.REJECTED : Outcome.INDEXED;
        return switch (shape) {
            case "absent" -> new Input(shape, new LinkedHashMap<>(), outcome(false, true));
            case "null" -> new Input(shape, doc(null), outcome(false, true));
            case "single" -> new Input(shape, doc(v.get(0)), Outcome.INDEXED);
            // a one-element array carries no shape information, so strict columnar rebuilds it as the scalar
            case "single_element_array" -> new Input(shape, doc(listOf(v.get(0))), Outcome.INDEXED);
            case "array" -> new Input(shape, doc(listOf(v.get(0), v.get(1), v.get(2))), outcome(true, false));
            case "array_duplicates" -> new Input(shape, doc(listOf(v.get(0), v.get(0), v.get(1))), outcome(true, false));
            // nullability=false rejects a null or absent field, not a null element inside an array (see DocumentParserContext)
            case "array_with_null" -> new Input(shape, doc(listOf(v.get(0), null, v.get(1))), outcome(true, false));
            case "empty_array" -> new Input(shape, doc(listOf()), outcome(false, true));
            case "nested_array" -> new Input(shape, doc(listOf(listOf(v.get(0)), listOf(v.get(1), v.get(2)))), outcome(true, false));
            case "long_array" -> new Input(shape, doc(longArray(v)), outcome(true, false));
            case "edge" -> edgeValues().isEmpty() ? null : new Input(shape, doc(randomFrom(edgeValues())), Outcome.INDEXED);
            case "malformed" -> IGNORE_MALFORMED_TYPES.contains(type)
                ? new Input(shape, doc("not-a-" + type), malformedKept() ? Outcome.INDEXED : Outcome.REJECTED)
                : null;
            case "as_string" -> NUMERIC_TYPES.contains(type) || type.equals("boolean")
                ? new Input(shape, doc(String.valueOf(v.get(1))), Outcome.INDEXED)
                : null;
            case "empty_string" -> type.equals("keyword") || type.equals("text") ? new Input(shape, doc(""), Outcome.INDEXED) : null;
            case "object_array" -> {
                if (field.inObject() == false) {
                    yield null;
                }
                // the field repeated across the elements of an object array is one multi-valued field once the object is flattened
                Map<String, Object> objectArray = new LinkedHashMap<>();
                objectArray.put(OBJECT, listOf(doc(v.get(0)), doc(v.get(1))));
                yield new Input(shape, doc(listOf(v.get(0), v.get(1))), outcome(true, false), objectArray);
            }
            case "dotted_path" -> {
                if (field.inObject() == false) {
                    yield null;
                }
                Map<String, Object> dotted = new LinkedHashMap<>();
                dotted.put(OBJECT + "." + FIELD, v.get(0));
                yield new Input(shape, doc(v.get(0)), Outcome.INDEXED, dotted);
            }
            case "unmapped_empty_object_sibling" -> {
                // an unmapped empty object produces no leaf, so the dynamic setting is the only thing that decides whether it is accepted
                Map<String, Object> withEmptySibling = doc(v.get(2));
                withEmptySibling.put(EMPTY_OBJECT_SIBLING, new LinkedHashMap<>());
                yield new Input(shape, withEmptySibling, siblingOutcome);
            }
            case "unmapped_sibling" -> {
                Map<String, Object> withSibling = doc(v.get(2));
                withSibling.put(SIBLING, randomAlphaOfLength(between(1, 10)));
                yield new Input(shape, withSibling, siblingOutcome);
            }
            default -> throw new AssertionError("unknown shape [" + shape + "]");
        };
    }

    /** The logsdb default mapping requires a timestamp in every document; a later position gets a later timestamp, as logs arrive. */
    private static void addTimestamp(Input input, int position) {
        String timestamp = DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.formatMillis(TIMESTAMP_BASE + position * 1000L);
        input.source().put(TIMESTAMP, timestamp);
        if (input.json() != null) {
            input.json().put(TIMESTAMP, timestamp);
        }
    }

    /** The document as sent: the explicit json form when the input has one, else the logical form nested under the sub-object. */
    Map<String, Object> asJson(Input input) {
        if (input.json() != null) {
            return input.json();
        }
        if (field.inObject() == false) {
            return input.source();
        }
        Map<String, Object> json = new LinkedHashMap<>();
        Map<String, Object> inner = new LinkedHashMap<>();
        for (Map.Entry<String, Object> e : input.source().entrySet()) {
            if (e.getKey().equals(TIMESTAMP)) {
                json.put(e.getKey(), e.getValue());
            } else {
                inner.put(e.getKey(), e.getValue());
            }
        }
        if (inner.isEmpty() == false) {
            json.put(OBJECT, inner);
        }
        return json;
    }

    /** Text the exception of a predicted rejection must contain: the rule the shape breaks, so a rejection for another reason fails. */
    String rejection(Input input) {
        return switch (input.shape()) {
            // FieldMapper#rethrowAsDocumentParsingException names the field and type for any exception; CoveringArrayIndex checks the cause
            case "malformed" -> "failed to parse field [" + field.path() + "] of type [" + type + "]";
            case "unmapped_sibling", "unmapped_empty_object_sibling" -> "mapping set to strict";
            case "absent", "null", "empty_array" -> "[nullability=false]";
            case "array", "array_duplicates", "array_with_null", "nested_array", "long_array", "object_array" -> "[multi_value=false]";
            default -> throw new AssertionError("shape [" + input.shape() + "] is never predicted rejected");
        };
    }

    /**
     * The values the field keeps in doc values for {@code input}, in document order, as a block holds them: nulls, malformed and ignored
     * values dropped.
     */
    List<Object> docValues(Input input) {
        if (input.shape().equals("malformed") || input.source().containsKey(FIELD) == false) {
            return List.of();
        }
        Object value = input.source().get(FIELD);
        List<Object> flat = new ArrayList<>();
        if (value instanceof List<?> list) {
            flatten(list, flat);
        } else {
            flat.add(value);
        }
        if (input.outcome() == Outcome.FIELD_IGNORED && field.multiValueAllowed() == false && flat.size() > 1) {
            // the values after the first go to the failure column. A null that broke the nullability rule needs nothing here: such a
            // field has no null_value, so blockScalar drops it
            flat = flat.subList(0, 1);
        }
        List<Object> out = new ArrayList<>();
        for (Object o : flat) {
            Object b = field.blockScalar(o);
            if (b != null) {
                out.add(b);
            }
        }
        return out;
    }

    /**
     * The outcome for a field value that is an array (multi-value rule) or carries a null (nullability rule). The keyword multi-field
     * takes all three rules from the index settings, not from the field, and has no null_value. It sees every value, even one the field
     * sent to its failure column (FieldMapper#parse), so it can reject the document whether or not the field ignored the value.
     */
    private Outcome outcome(boolean isArray, boolean hasNull) {
        boolean violation = (isArray && field.multiValueAllowed() == false) || (hasNull && nullAllowed() == false);
        boolean ignore = row.is("field.on_failure", ABSENT) ? row.is("index.on_failure", "ignore") : row.is("field.on_failure", "ignore");
        boolean subViolation = row.is("multi_field", "keyword")
            && ((isArray && row.is("index.multi_value", "false")) || (hasNull && row.is("index.nullability", "false")));
        if ((violation && ignore == false) || (subViolation && row.is("index.on_failure", "ignore") == false)) {
            return Outcome.REJECTED;
        }
        return violation ? Outcome.FIELD_IGNORED : Outcome.INDEXED;
    }

    /**
     * The field parameter when set, else the index setting. A field with a null_value is nullable regardless, since the null is replaced
     * before enforcement.
     */
    private boolean nullAllowed() {
        boolean nullable = row.is("field.nullability", ABSENT) ? row.is("index.nullability", "true") : row.is("field.nullability", "true");
        return nullable || row.is("null_value", "set");
    }

    /** Whether a malformed value is kept: the field parameter when set, else the index setting. */
    private boolean malformedKept() {
        return row.is("field.ignore_malformed", ABSENT)
            ? row.is("index.ignore_malformed", "true")
            : row.is("field.ignore_malformed", "true");
    }

    private Object randomValue() {
        return switch (type) {
            case "keyword" -> randomAlphanumericOfLength(between(1, 10));
            case "text" -> randomAlphaOfLength(between(1, 6)) + " " + randomAlphaOfLength(between(1, 6));
            case "long" -> randomLong();
            case "integer" -> randomInt();
            case "short" -> (int) randomShort();
            case "byte" -> (int) randomByte();
            case "double" -> randomDoubleBetween(-1e6, 1e6, true);
            case "float" -> (float) randomDoubleBetween(-1e6, 1e6, true);
            case "half_float" -> HalfFloatPoint.sortableShortToHalfFloat(
                HalfFloatPoint.halfFloatToSortableShort((float) randomDoubleBetween(-1000, 1000, true))
            );
            case "boolean" -> randomBoolean();
            case "date" -> DateFieldMapper.DEFAULT_DATE_TIME_FORMATTER.formatMillis(randomLongBetween(0, 1L << 40));
            case "date_nanos" -> DateFieldMapper.DEFAULT_DATE_TIME_NANOS_FORMATTER.formatNanos(randomLongBetween(0, 1L << 60));
            case "ip" -> NetworkAddress.format(randomIp(randomBoolean()));
            default -> throw new AssertionError(type);
        };
    }

    /** Values at the edges of the type's domain or in a non-canonical spelling that the field accepts. */
    private List<Object> edgeValues() {
        return switch (type) {
            case "keyword", "text" -> List.of("héllo wörld ✓", " leading", "a\tb\nc");
            case "long" -> List.of(Long.MIN_VALUE, Long.MAX_VALUE, 0L);
            case "integer" -> List.of(Integer.MIN_VALUE, Integer.MAX_VALUE, 0);
            case "short" -> List.of((int) Short.MIN_VALUE, (int) Short.MAX_VALUE, 0);
            case "byte" -> List.of((int) Byte.MIN_VALUE, (int) Byte.MAX_VALUE, 0);
            case "double" -> List.of(-0.0d, Double.MAX_VALUE, Double.MIN_VALUE);
            case "float" -> List.of(-0.0f, Float.MAX_VALUE, Float.MIN_VALUE);
            case "half_float" -> List.of(-0.0f, 65504f, 6.1035156E-5f);
            case "boolean" -> List.of();
            case "date" -> List.of(0L, "2024-06-01T12:00:00+02:00", "2024-06-01", "1700000000000");
            case "date_nanos" -> List.of(0L, "2024-06-01T12:00:00.123456789+02:00", "2024-06-01");
            case "ip" -> List.of("::1", "::ffff:10.1.2.3", "2001:DB8::1");
            default -> throw new AssertionError(type);
        };
    }

    /** Three random values of the field's type, distinct where the type has enough values (booleans repeat). */
    private List<Object> distinctValues() {
        List<Object> values = new ArrayList<>();
        while (values.size() < 3) {
            Object v = randomValue();
            if (values.contains(v) == false || type.equals("boolean")) {
                values.add(v);
            }
        }
        return values;
    }

    /** Thirty values drawn from the three distinct ones, so arrays longer than a few slots are covered. */
    private static List<Object> longArray(List<Object> v) {
        List<Object> l = new ArrayList<>();
        for (int i = 0; i < 30; i++) {
            l.add(randomFrom(v));
        }
        return l;
    }

    private static Map<String, Object> doc(Object fieldValue) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put(FIELD, fieldValue);
        return m;
    }

    private static List<Object> listOf(Object... values) {
        return new ArrayList<>(Arrays.asList(values));
    }
}
