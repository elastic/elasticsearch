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
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.time.DateUtils;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MapperServiceTestCase;
import org.elasticsearch.index.mapper.coveringarray.CoveringArrayDocuments.Input;
import org.elasticsearch.test.coveringarray.CoveringArray.Row;

import java.util.Collections;
import java.util.Comparator;
import java.util.List;

import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * The index sort oracle: under {@code index.sort} asc or desc, the documents of the row's index must be in the order of the field. A
 * document's sort key is the smallest ({@code index.sort.mode} min) or largest (max) value the field keeps in doc values, and documents
 * without a value come first or last ({@code index.sort.missing}) whatever the order (for numeric types, see {@link #missingKey}).
 * Lucene gets these keys from the field's own sort code when it flushes and merges a segment; for the types ColumNAR stores, that code
 * decodes the ColumNAR column. The documents are written to a real index through {@link CoveringArrayIndex#write}.
 * <p>
 * Under {@code index.sort=default} the index has the mode's own sort, on {@code @timestamp}: a date field with plain sorted-numeric doc
 * values, which none of the row's parameters change. It runs no code this suite tests, so those rows build no index and check nothing.
 */
@TestMethodProviders(CoveringArrayTestMethods.class)
public class IndexSortCoveringArrayTests extends MapperServiceTestCase {

    /**
     * Compares two values of the field. The values of a row all have the one Java type CoveringArrayDocuments#docValues gives the field's
     * type (BytesRef, Long, Integer, Double or Boolean), whose natural order is the order the index sort puts them in.
     */
    @SuppressWarnings("unchecked")
    private static final Comparator<Object> NATURAL = (a, b) -> ((Comparable<Object>) a).compareTo(b);

    @ParametersFactory(argumentFormatting = "%s")
    public static Iterable<Object[]> rows() {
        return CoveringArrayParameters.rows();
    }

    private final Row row;
    private final CoveringArrayField field;
    private final CoveringArrayIndex index;
    private final CoveringArrayDocuments documents;

    public IndexSortCoveringArrayTests(Row row) {
        this.row = row;
        this.field = new CoveringArrayField(row);
        this.index = new CoveringArrayIndex(field);
        this.documents = new CoveringArrayDocuments(field);
    }

    public void testIndexSort() throws Exception {
        if (row.is("index.sort", "default")) {
            return;
        }
        // the runner seeds a test from its method name alone, so without this every row would draw the same values
        RandomizedContext.current().runWithPrivateRandomness(randomLong() ^ row.toString().hashCode(), () -> {
            MapperService mapperService = createMapperService(index.settings(), index.mapping());
            assertWarnings(index.warnings());
            index.write(mapperService, documents, this::check);
            return null;
        });
    }

    /**
     * Walks the documents in doc id order and checks that no key comes before the key of the document ahead of it. Documents with equal
     * keys may come in any order: a segment keeps them in the order they were written, but a merge orders them by the position of their
     * segment in the merge, which the merge policy picks (MultiSorter).
     */
    private void check(DirectoryReader reader, List<Input> docs, MapperService mapperService) {
        Comparator<Object> byKey = row.is("index.sort", "desc") ? NATURAL.reversed() : NATURAL;
        Comparator<Object> order = row.is("index.sort.missing", "_first") ? Comparator.nullsFirst(byKey) : Comparator.nullsLast(byKey);
        for (int doc = 1; doc < docs.size(); doc++) {
            Input before = docs.get(doc - 1);
            Input input = docs.get(doc);
            Object beforeKey = sortKey(before);
            Object key = sortKey(input);
            String where = Strings.format(
                "doc %d shape [%s] input %s key %s is after shape [%s] input %s key %s",
                doc,
                input.shape(),
                input.source(),
                key,
                before.shape(),
                before.source(),
                beforeKey
            );
            assertThat(where, order.compare(beforeKey, key), lessThanOrEqualTo(0));
        }
    }

    /** The value the index sort orders the document by; null when the field keeps no value and the sort keeps such documents apart. */
    private Object sortKey(Input input) {
        List<Object> values = documents.docValues(input);
        if (values.isEmpty()) {
            return missingKey();
        }
        return row.is("index.sort.mode", "min") ? Collections.min(values, NATURAL) : Collections.max(values, NATURAL);
    }

    /**
     * The key of a document without a value. A numeric sort has no place of its own for such documents: ES gives them the smallest or
     * largest value of the type's sort type, the smallest when they go first in an ascending sort or last in a descending one
     * (IndexFieldData.XFieldComparatorSource#missingObject; 0 and DateUtils.MAX_NANOSECOND for date_nanos, LongValuesComparatorSource),
     * so a document holding that value sorts among them. A string sort places them first or last on its own (SortField.STRING_FIRST).
     */
    private Object missingKey() {
        boolean min = row.is("index.sort.missing", "_first") ^ row.is("index.sort", "desc");
        return switch (field.type()) {
            // boolean sorts as a long, whose smallest and largest values are never 0 or 1, so its missing documents stay apart
            case "keyword", "text", "ip", "boolean" -> null;
            case "integer", "short", "byte" -> min ? Integer.MIN_VALUE : Integer.MAX_VALUE;
            case "long", "date" -> min ? Long.MIN_VALUE : Long.MAX_VALUE;
            case "date_nanos" -> min ? 0L : DateUtils.MAX_NANOSECOND;
            // a float sorts on infinity, which docValues holds as a double like the float's values
            case "double", "float" -> min ? Double.NEGATIVE_INFINITY : Double.POSITIVE_INFINITY;
            default -> throw new AssertionError(field.type());
        };
    }
}
