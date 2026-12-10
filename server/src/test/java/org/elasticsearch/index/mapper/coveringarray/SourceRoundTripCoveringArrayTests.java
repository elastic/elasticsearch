/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper.coveringarray;

import com.carrotsearch.randomizedtesting.RandomizedContext;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;
import com.carrotsearch.randomizedtesting.annotations.TestMethodProviders;

import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.LeafReaderContext;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.SourceFieldMetrics;
import org.elasticsearch.index.mapper.coveringarray.CoveringArrayDocuments.Input;
import org.elasticsearch.index.mapper.coveringarray.CoveringArrayDocuments.Outcome;
import org.elasticsearch.search.lookup.SourceProvider;
import org.elasticsearch.test.coveringarray.CoveringArray.Row;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.index.mapper.coveringarray.CoveringArrayDocuments.SIBLING;
import static org.elasticsearch.index.mapper.coveringarray.CoveringArrayDocuments.TIMESTAMP;
import static org.elasticsearch.index.mapper.coveringarray.CoveringArrayField.FIELD;
import static org.elasticsearch.index.mapper.coveringarray.CoveringArrayField.OBJECT;
import static org.elasticsearch.index.mapper.coveringarray.CoveringArrayField.flatten;
import static org.hamcrest.Matchers.equalTo;

/**
 * The source round trip oracle: the source rebuilt from the index (synthetic source, or columnar stored source) must match the input
 * document as the row's index is predicted to rebuild it.
 */
@TestMethodProviders(CoveringArrayTestMethods.class)
public class SourceRoundTripCoveringArrayTests extends MapperServiceTestCase {

    @ParametersFactory(argumentFormatting = "%s")
    public static Iterable<Object[]> rows() {
        return CoveringArrayParameters.rows();
    }

    private final Row row;
    private final CoveringArrayField field;
    private final String type;
    private final CoveringArrayIndex index;
    private final CoveringArrayDocuments documents;

    public SourceRoundTripCoveringArrayTests(Row row) {
        this.row = row;
        this.field = new CoveringArrayField(row);
        this.type = field.type();
        this.index = new CoveringArrayIndex(field);
        this.documents = new CoveringArrayDocuments(field);
    }

    public void testSourceRoundTrip() throws Exception {
        // the runner seeds a test from its method name alone, so without this every row would draw the same values
        RandomizedContext.current().runWithPrivateRandomness(randomLong() ^ row.toString().hashCode(), () -> {
            MapperService mapperService = createMapperService(index.settings(), index.mapping());
            assertWarnings(index.warnings());
            index.write(mapperService, documents, this::check);
            return null;
        });
    }

    /** Reads back the source of every indexed document and compares it with the predicted source. */
    private void check(DirectoryReader reader, List<Input> docs, MapperService mapperService) throws IOException {
        LeafReaderContext ctx = reader.leaves().get(0);
        SourceProvider provider = SourceProvider.fromLookup(mapperService.mappingLookup(), null, SourceFieldMetrics.NOOP, null);
        for (int i = 0; i < docs.size(); i++) {
            Input input = docs.get(i);
            Map<String, Object> actual = normalizeNumbersMap(provider.getSource(ctx, i).source());
            Map<String, Object> expected = normalizeNumbersMap(expectedSource(input));
            assertThat("shape [" + input.shape() + "] input " + input.source(), actual, equalTo(expected));
        }
        // auto_text decides the type of a dynamically mapped string (DynamicFieldsBuilder#newDynamicStringField); text and keyword rebuild
        // the same source, so only the mapping shows it
        if (field.siblingDynamic().equals("true") && docs.stream().anyMatch(d -> d.source().containsKey(SIBLING))) {
            String sibling = field.inObject() ? OBJECT + "." + SIBLING : SIBLING;
            String expectedType = row.is("auto_text", "true") ? "text" : "keyword";
            assertThat("type of the dynamically mapped sibling", mapperService.fieldType(sibling).typeName(), equalTo(expectedType));
        }
    }

    private Map<String, Object> expectedSource(Input input) {
        // columnar_stored source is reconstructed from the mapped columns at index time, so it follows the synthetic source rules
        Map<String, Object> expected = new LinkedHashMap<>();
        expected.put(TIMESTAMP, input.source().get(TIMESTAMP));
        if (input.source().containsKey(FIELD)) {
            Object value = input.source().get(FIELD);
            // a null singleton is rebuilt only through null_value
            boolean droppedNull = value == null && row.is("null_value", "set") == false;
            // strict columnar rebuilds arrays from offsets only when they carry shape information, so [] is not rebuilt
            boolean droppedEmpty = value instanceof List<?> l && l.isEmpty();
            if (droppedNull == false && droppedEmpty == false) {
                Object expectedValue = expectedSyntheticValue(value, input.shape().equals("malformed"));
                if (input.outcome() == Outcome.FIELD_IGNORED
                    && field.multiValueAllowed() == false
                    && expectedValue instanceof List<?> list) {
                    // under multi_value=false the values after the first go to the failure column as raw tokens. A null element is
                    // dropped unless null_value makes it a value, and is then rebuilt as the raw null rather than the null_value
                    List<Object> flatInput = new ArrayList<>();
                    flatten((List<?>) value, flatInput);
                    List<Object> raw = new ArrayList<>();
                    for (int i = 0; i < flatInput.size(); i++) {
                        if (flatInput.get(i) == null) {
                            if (row.is("null_value", "set")) {
                                raw.add(null);
                            }
                        } else {
                            raw.add(i == 0 ? list.get(0) : flatInput.get(i));
                        }
                    }
                    expectedValue = raw;
                }
                if (expectedValue != null) {
                    expected.put(FIELD, expectedValue);
                }
            }
        }
        // the empty object sibling is never rebuilt: an empty object produces no leaf, so nothing is written for it
        // true maps the unmapped sibling, and flattened absorbs it into the _unmapped sink, which rebuilds it under its own path
        // (UnmappedSinkSyntheticFieldLoader); strict rejects the document
        if (input.source().containsKey(SIBLING)) {
            expected.put(SIBLING, input.source().get(SIBLING));
        }
        return asDotted(expected);
    }

    /** The field value as synthetic source is expected to rebuild it: scalars canonicalised, nested arrays flattened, order kept. */
    private Object expectedSyntheticValue(Object value, boolean malformed) {
        if (malformed) {
            return value;
        }
        if (value instanceof List<?> list) {
            List<Object> flat = new ArrayList<>();
            flatten(list, flat);
            if (flat.size() == 1 && flat.get(0) != null) {
                // a lone value writes no offsets entry, so it comes back as a scalar
                return field.canonical(flat.get(0));
            }
            List<Object> out = new ArrayList<>();
            for (Object o : flat) {
                Object canonical = field.canonical(o);
                // strict columnar drops a null element that null_value does not replace (ColumnarNullPolicy)
                if (canonical != null) {
                    out.add(canonical);
                }
            }
            return out;
        }
        return field.canonical(value);
    }

    /** Strict columnar auto-flattens objects, so source rebuilds a field under an object with its dotted path rather than nested. */
    private Map<String, Object> asDotted(Map<String, Object> logical) {
        if (field.inObject() == false) {
            return logical;
        }
        Map<String, Object> dotted = new LinkedHashMap<>();
        for (Map.Entry<String, Object> e : logical.entrySet()) {
            dotted.put(e.getKey().equals(TIMESTAMP) ? e.getKey() : OBJECT + "." + e.getKey(), e.getValue());
        }
        return dotted;
    }

    /**
     * Integers and floats come back from JSON as whatever fits; compare by widening to long and double. A float or half_float is printed
     * as the shortest decimal that identifies it, which is not the double nearest to it, so both sides are compared on the float grid.
     */
    private Object normalizeNumbers(Object value) {
        if (value instanceof List<?> list) {
            List<Object> out = new ArrayList<>();
            for (Object o : list) {
                out.add(normalizeNumbers(o));
            }
            return out;
        }
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> out = new LinkedHashMap<>();
            for (Map.Entry<?, ?> e : map.entrySet()) {
                out.put((String) e.getKey(), normalizeNumbers(e.getValue()));
            }
            return out;
        }
        if (value instanceof Integer || value instanceof Long) {
            return ((Number) value).longValue();
        }
        if (value instanceof Float || value instanceof Double) {
            double d = ((Number) value).doubleValue();
            return type.equals("float") || type.equals("half_float") ? (double) (float) d : d;
        }
        return value;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> normalizeNumbersMap(Map<String, Object> m) {
        return (Map<String, Object>) normalizeNumbers(m);
    }
}
