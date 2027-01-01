/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.sort;

import org.apache.lucene.search.FieldComparatorSource;
import org.apache.lucene.search.FieldDoc;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.search.TopDocs;
import org.apache.lucene.search.TopFieldDocs;
import org.apache.lucene.search.TotalHits;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.test.ESTestCase;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

/**
 * Tests the sort type validation done when merging the top docs of shards. The main scenario is a sort on a field that is mapped
 * in some of the searched indices only, with an {@code unmapped_type} that differs from the mapped type: the shards of the indices
 * where the field is not mapped return docs with null sort values and a placeholder sort type that must not conflict.
 */
public class SortFieldValidationTests extends ESTestCase {

    private static final String FIELD = "field";

    public void testPlaceholderDoesNotConflictWithNumericShard() {
        for (boolean inGivenOrder : new boolean[] { true, false }) {
            TopFieldDocs mapped = shard(numeric(SortField.Type.FLOAT, false), 0, 3.14f);
            TopFieldDocs unmapped = shard(placeholder(false, SortField.STRING_LAST), 1, (Object) null);

            Sort sort = validate(inGivenOrder, mapped, unmapped);

            assertThat(sort.getSort()[0].getType(), equalTo(SortField.Type.FLOAT));
            assertThat(((FieldDoc) unmapped.scoreDocs[0]).fields[0], equalTo(Float.POSITIVE_INFINITY));
        }
    }

    public void testPlaceholderDocsAreMergedLastByDefault() {
        for (boolean inGivenOrder : new boolean[] { true, false }) {
            TopFieldDocs mapped = shard(numeric(SortField.Type.DOUBLE, false), 0, 3.14, 5.0);
            TopFieldDocs unmapped = shard(placeholder(false, SortField.STRING_LAST), 10, (Object) null);

            Sort sort = validate(inGivenOrder, mapped, unmapped);

            assertThat(mergedDocIds(sort, mapped, unmapped), equalTo(List.of(0, 1, 10)));
        }
    }

    public void testPlaceholderDocsAreMergedFirstWhenMissingFirst() {
        for (boolean inGivenOrder : new boolean[] { true, false }) {
            TopFieldDocs mapped = shard(numeric(SortField.Type.DOUBLE, false), 0, 3.14, 5.0);
            TopFieldDocs unmapped = shard(placeholder(false, SortField.STRING_FIRST), 10, (Object) null);

            Sort sort = validate(inGivenOrder, mapped, unmapped);

            assertThat(mergedDocIds(sort, mapped, unmapped), equalTo(List.of(10, 0, 1)));
        }
    }

    public void testPlaceholderDocsAreMergedLastOnDescendingSort() {
        for (boolean inGivenOrder : new boolean[] { true, false }) {
            // for a descending sort that puts missing values last, the string sort field is built with STRING_FIRST
            TopFieldDocs mapped = shard(numeric(SortField.Type.DOUBLE, true), 0, 5.0, 3.14);
            TopFieldDocs unmapped = shard(placeholder(true, SortField.STRING_FIRST), 10, (Object) null);

            Sort sort = validate(inGivenOrder, mapped, unmapped);

            assertThat(mergedDocIds(sort, mapped, unmapped), equalTo(List.of(0, 1, 10)));
        }
    }

    public void testPlaceholderDocsAreMergedFirstOnDescendingSortWhenMissingFirst() {
        for (boolean inGivenOrder : new boolean[] { true, false }) {
            TopFieldDocs mapped = shard(numeric(SortField.Type.DOUBLE, true), 0, 5.0, 3.14);
            TopFieldDocs unmapped = shard(placeholder(true, SortField.STRING_LAST), 10, (Object) null);

            Sort sort = validate(inGivenOrder, mapped, unmapped);

            assertThat(mergedDocIds(sort, mapped, unmapped), equalTo(List.of(10, 0, 1)));
        }
    }

    public void testPlaceholderWithIntAndLongShards() {
        TopFieldDocs intShard = shard(numeric(SortField.Type.INT, false), 0, 7);
        TopFieldDocs longShard = shard(numeric(SortField.Type.LONG, false), 1, 8L);
        TopFieldDocs unmapped = shard(placeholder(false, SortField.STRING_LAST), 10, (Object) null);

        Sort sort = validate(true, intShard, longShard, unmapped);

        assertThat(sort.getSort()[0].getType(), equalTo(SortField.Type.LONG));
        assertThat(((FieldDoc) unmapped.scoreDocs[0]).fields[0], equalTo(Long.MAX_VALUE));
        assertThat(mergedDocIds(sort, intShard, longShard, unmapped), equalTo(List.of(0, 1, 10)));
    }

    public void testPlaceholderWithIntShardOnly() {
        for (boolean inGivenOrder : new boolean[] { true, false }) {
            TopFieldDocs intShard = shard(numeric(SortField.Type.INT, false), 0, 3, 7);
            TopFieldDocs unmapped = shard(placeholder(false, SortField.STRING_LAST), 10, (Object) null);

            Sort sort = validate(inGivenOrder, intShard, unmapped);

            // no widening happens: the type stays INT and the placeholder must be an Integer
            assertThat(sort.getSort()[0].getType(), equalTo(SortField.Type.INT));
            assertThat(((FieldDoc) unmapped.scoreDocs[0]).fields[0], equalTo(Integer.MAX_VALUE));
            assertThat(mergedDocIds(sort, intShard, unmapped), equalTo(List.of(0, 1, 10)));
        }
    }

    public void testPlaceholderWithIntShardMissingFirst() {
        for (boolean inGivenOrder : new boolean[] { true, false }) {
            TopFieldDocs intShard = shard(numeric(SortField.Type.INT, false), 0, 3, 7);
            TopFieldDocs unmapped = shard(placeholder(false, SortField.STRING_FIRST), 10, (Object) null);

            Sort sort = validate(inGivenOrder, intShard, unmapped);

            assertThat(sort.getSort()[0].getType(), equalTo(SortField.Type.INT));
            assertThat(((FieldDoc) unmapped.scoreDocs[0]).fields[0], equalTo(Integer.MIN_VALUE));
            assertThat(mergedDocIds(sort, unmapped, intShard), equalTo(List.of(10, 0, 1)));
        }
    }

    public void testPlaceholderWithFloatAndLongShards() {
        TopFieldDocs floatShard = shard(numeric(SortField.Type.FLOAT, false), 0, 1.5f);
        TopFieldDocs longShard = shard(numeric(SortField.Type.LONG, false), 1, 8L);
        TopFieldDocs unmapped = shard(placeholder(false, SortField.STRING_FIRST), 10, (Object) null);

        Sort sort = validate(true, unmapped, floatShard, longShard);

        assertThat(sort.getSort()[0].getType(), equalTo(SortField.Type.DOUBLE));
        assertThat(((FieldDoc) unmapped.scoreDocs[0]).fields[0], equalTo(Double.NEGATIVE_INFINITY));
        assertThat(mergedDocIds(sort, unmapped, floatShard, longShard), equalTo(List.of(10, 0, 1)));
    }

    public void testSeveralPlaceholderShards() {
        TopFieldDocs unmapped1 = shard(placeholder(false, SortField.STRING_LAST), 10, (Object) null, null);
        TopFieldDocs mapped = shard(numeric(SortField.Type.LONG, false), 0, 3L);
        TopFieldDocs unmapped2 = shard(placeholder(false, SortField.STRING_LAST), 20, (Object) null);

        Sort sort = validate(true, unmapped1, mapped, unmapped2);

        assertThat(sort.getSort()[0].getType(), equalTo(SortField.Type.LONG));
        assertThat(mergedDocIds(sort, unmapped1, mapped, unmapped2).getFirst(), equalTo(0));
    }

    public void testOnlyPlaceholderShards() {
        TopFieldDocs unmapped1 = shard(placeholder(false, SortField.STRING_LAST), 0, (Object) null);
        TopFieldDocs unmapped2 = shard(placeholder(false, SortField.STRING_LAST), 1, (Object) null);

        Sort sort = validate(true, unmapped1, unmapped2);

        assertThat(sort.getSort()[0].getType(), equalTo(SortField.Type.STRING));
        assertThat(((FieldDoc) unmapped1.scoreDocs[0]).fields[0], nullValue());
        assertThat(((FieldDoc) unmapped2.scoreDocs[0]).fields[0], nullValue());
    }

    public void testStringShardWithValuesStillConflictsWithNumericShard() {
        for (boolean inGivenOrder : new boolean[] { true, false }) {
            TopFieldDocs strings = shard(mappedString(false, SortField.STRING_LAST), 0, new BytesRef("a"));
            TopFieldDocs numbers = shard(numeric(SortField.Type.LONG, false), 1, 8L);

            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> validate(inGivenOrder, strings, numbers));
            assertThat(e.getMessage(), containsString("incompatible sort types"));
        }
    }

    /**
     * A field mapped as a string conflicts with a numeric field even when none of the docs returned by its shard has a value: only
     * the field name of the sort field tells placeholders apart, so the outcome doesn't depend on the values that a shard returns,
     * for instance on the page when docs without a value are sorted first.
     */
    public void testMappedStringShardWithoutValuesStillConflictsWithNumericShard() {
        for (Object missingFirstOrLast : new Object[] { SortField.STRING_FIRST, SortField.STRING_LAST }) {
            for (boolean inGivenOrder : new boolean[] { true, false }) {
                TopFieldDocs strings = shard(mappedString(false, missingFirstOrLast), 10, null, null);
                TopFieldDocs numbers = shard(numeric(SortField.Type.LONG, false), 0, 5L, 12L);

                IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> validate(inGivenOrder, strings, numbers));
                assertThat(e.getMessage(), containsString("incompatible sort types"));
            }
        }
    }

    public void testPlaceholderWithSomeValuesStillConflictsWithNumericShard() {
        // an unmapped field has no values, a shard returning some can't be a placeholder whose values may be replaced
        TopFieldDocs strings = shard(placeholder(false, SortField.STRING_LAST), 0, null, new BytesRef("a"));
        TopFieldDocs numbers = shard(numeric(SortField.Type.LONG, false), 2, 8L);

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> validate(true, strings, numbers));
        assertThat(e.getMessage(), containsString("incompatible sort types"));
    }

    public void testNullValuesWithCustomMissingValueStillConflictWithNumericShard() {
        // a sort field that is neither STRING_FIRST nor STRING_LAST fills the missing values itself, it can't be a placeholder
        TopFieldDocs strings = shard(new SortField(SearchExecutionContext.ANONYMOUS_FIELD_NAME, SortField.Type.STRING), 0, (Object) null);
        TopFieldDocs numbers = shard(numeric(SortField.Type.LONG, false), 1, 8L);

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> validate(true, strings, numbers));
        assertThat(e.getMessage(), containsString("incompatible sort types"));
    }

    public void testPlaceholderWithNonNumericNonStringShardStillConflicts() {
        TopFieldDocs scores = shard(SortField.FIELD_SCORE, 0, 1.0f);
        TopFieldDocs unmapped = shard(placeholder(false, SortField.STRING_LAST), 1, (Object) null);

        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> validate(true, scores, unmapped));
        assertThat(e.getMessage(), containsString("incompatible sort types"));
    }

    public void testPlaceholderMissingValueMatchesTheValuesGivenToPlaceholderDocs() {
        SortField last = placeholder(false, SortField.STRING_LAST);
        SortField first = placeholder(false, SortField.STRING_FIRST);
        for (Object max : new Object[] {
            Integer.MAX_VALUE,
            Long.MAX_VALUE,
            Float.POSITIVE_INFINITY,
            Double.POSITIVE_INFINITY,
            "Infinity" }) {
            assertTrue(SortFieldValidation.isPlaceholderMissingValue(last, max));
            assertFalse(SortFieldValidation.isPlaceholderMissingValue(first, max));
        }
        for (Object min : new Object[] {
            Integer.MIN_VALUE,
            Long.MIN_VALUE,
            Float.NEGATIVE_INFINITY,
            Double.NEGATIVE_INFINITY,
            "-Infinity" }) {
            assertTrue(SortFieldValidation.isPlaceholderMissingValue(first, min));
            assertFalse(SortFieldValidation.isPlaceholderMissingValue(last, min));
        }
        assertFalse(SortFieldValidation.isPlaceholderMissingValue(last, 3.14));
        assertFalse(SortFieldValidation.isPlaceholderMissingValue(last, "foo"));
        assertFalse(SortFieldValidation.isPlaceholderMissingValue(new SortField(FIELD, SortField.Type.STRING), Long.MAX_VALUE));
    }

    public void testCustomSortFieldDoesNotDisableMixedNumericRewrite() {
        for (boolean customFirst : new boolean[] { true, false }) {
            for (boolean inGivenOrder : new boolean[] { true, false }) {
                SortField custom = customSortField();
                SortField longSort = numeric(SortField.Type.LONG, true);
                SortField intSort = numeric(SortField.Type.INT, true);
                TopFieldDocs longShard = shard(
                    customFirst ? new SortField[] { custom, longSort } : new SortField[] { longSort, custom },
                    0,
                    customFirst ? new Object[] { 1.0, 12345L } : new Object[] { 12345L, 1.0 }
                );
                TopFieldDocs intShard = shard(
                    customFirst ? new SortField[] { custom, intSort } : new SortField[] { intSort, custom },
                    1,
                    customFirst ? new Object[] { 2.0, 777 } : new Object[] { 777, 2.0 }
                );

                Sort sort = validate(inGivenOrder, longShard, intShard);

                int numericPosition = customFirst ? 1 : 0;
                int customPosition = customFirst ? 0 : 1;
                assertThat(sort.getSort()[numericPosition].getType(), equalTo(SortField.Type.LONG));
                assertThat(sort.getSort()[customPosition].getType(), equalTo(SortField.Type.CUSTOM));
                assertThat(((FieldDoc) intShard.scoreDocs[0]).fields[numericPosition], equalTo(777L));
            }
        }
    }

    public void testCustomSortFieldDoesNotDisableIncompatibleSortTypeValidation() {
        for (boolean customFirst : new boolean[] { true, false }) {
            SortField longSort = numeric(SortField.Type.LONG, false);
            SortField stringSort = mappedString(false, SortField.STRING_LAST);
            SortField custom = customSortField();
            TopFieldDocs longShard = shard(
                customFirst ? new SortField[] { custom, longSort } : new SortField[] { longSort, custom },
                0,
                customFirst ? new Object[] { 1.0, 12345L } : new Object[] { 12345L, 1.0 }
            );
            TopFieldDocs stringShard = shard(
                customFirst ? new SortField[] { custom, stringSort } : new SortField[] { stringSort, custom },
                1,
                customFirst ? new Object[] { 2.0, new BytesRef("777") } : new Object[] { new BytesRef("777"), 2.0 }
            );

            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> validate(true, longShard, stringShard));
            assertThat(e.getMessage(), containsString("incompatible sort types"));
        }
    }

    public void testCustomSortFieldCanCoexistWithRewrittenDoubleSortField() {
        TopFieldDocs localShard = shard(new SortField[] { customSortField(), numeric(SortField.Type.LONG, false) }, 0, 1.0, 12345L);
        TopFieldDocs remoteShard = shard(
            new SortField[] { numeric(SortField.Type.DOUBLE, false), numeric(SortField.Type.INT, false) },
            1,
            2.0,
            777
        );

        Sort sort = validate(true, localShard, remoteShard);

        assertThat(sort.getSort()[0].getType(), equalTo(SortField.Type.DOUBLE));
        assertThat(sort.getSort()[1].getType(), equalTo(SortField.Type.LONG));
    }

    public void testOnlyCustomSortFieldsAreKept() {
        TopFieldDocs first = shard(new SortField[] { customSortField() }, 0, 1.0);
        TopFieldDocs second = shard(new SortField[] { customSortField() }, 1, 2.0);

        Sort sort = validate(true, first, second);

        assertThat(sort.getSort()[0].getType(), equalTo(SortField.Type.CUSTOM));
    }

    private static Sort validate(boolean inGivenOrder, TopFieldDocs... shards) {
        List<TopFieldDocs> results = new ArrayList<>(List.of(shards));
        if (inGivenOrder == false) {
            Collections.reverse(results);
        }
        return SortFieldValidation.validateAndMaybeRewrite(results, results.getFirst().fields);
    }

    /** Merges the shards in the given order, the same way as the coordinating node does, and returns the doc ids in merged order. */
    private static List<Integer> mergedDocIds(Sort sort, TopFieldDocs... shards) {
        TopDocs merged = TopDocs.merge(sort, 0, 10, shards);
        List<Integer> docIds = new ArrayList<>();
        for (var scoreDoc : merged.scoreDocs) {
            docIds.add(scoreDoc.doc);
        }
        return docIds;
    }

    /** A sort field whose type cannot be resolved, as produced for instance by a geo distance sort. */
    private static SortField customSortField() {
        return new SortField("location", (FieldComparatorSource) null);
    }

    private static SortField numeric(SortField.Type type, boolean reverse) {
        return new SortField(FIELD, type, reverse);
    }

    /** The sort field of a shard where the field is unmapped, built from the anonymous field type of {@code unmapped_type}. */
    private static SortField placeholder(boolean reverse, Object missingFirstOrLast) {
        return new SortField(SearchExecutionContext.ANONYMOUS_FIELD_NAME, SortField.Type.STRING, reverse, missingFirstOrLast);
    }

    /** The sort field of a shard where the field is mapped as a string. */
    private static SortField mappedString(boolean reverse, Object missingFirstOrLast) {
        return new SortField(FIELD, SortField.Type.STRING, reverse, missingFirstOrLast);
    }

    private static TopFieldDocs shard(SortField sortField, int firstDocId, Object... sortValues) {
        FieldDoc[] docs = new FieldDoc[sortValues.length];
        for (int i = 0; i < sortValues.length; i++) {
            docs[i] = new FieldDoc(firstDocId + i, Float.NaN, new Object[] { sortValues[i] });
        }
        return new TopFieldDocs(new TotalHits(docs.length, TotalHits.Relation.EQUAL_TO), docs, new SortField[] { sortField });
    }

    private static TopFieldDocs shard(SortField[] sortFields, int docId, Object... sortValues) {
        FieldDoc[] docs = new FieldDoc[] { new FieldDoc(docId, Float.NaN, sortValues) };
        return new TopFieldDocs(new TotalHits(1, TotalHits.Relation.EQUAL_TO), docs, sortFields);
    }
}
