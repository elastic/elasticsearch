/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.core.expression;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;

public class DatasetFieldAttributeTests extends ESTestCase {
    private static final DatasetField ID = DatasetField.value("id", DataType.LONG, false);
    private static final DatasetField ANSWERS = DatasetField.list("answers", true, DatasetField.value("e", DataType.KEYWORD, true));
    private static final DatasetField TAGS = DatasetField.map(
        "tags",
        true,
        DatasetField.value("k", DataType.KEYWORD, false),
        DatasetField.value("v", DataType.LONG, true)
    );

    private static ReferenceAttribute reference(Attribute attr) {
        return new ReferenceAttribute(Source.EMPTY, null, attr.name(), attr.dataType(), attr.nullable(), attr.id(), attr.synthetic());
    }

    /** The class is picked from the field: a list or a map is the nested attribute, and anything else the value column. */
    public void testColumnPicksTheClassFromTheField() {
        DatasetField odd = DatasetField.value("odd", DataType.UNSUPPORTED, true);
        DatasetField struct = DatasetField.struct("s", true, Map.of("id", ID));
        for (DatasetField field : List.of(ID, odd, struct)) {
            assertThat(field.name(), DatasetFieldAttribute.column(Source.EMPTY, field).getClass(), equalTo(DatasetFieldAttribute.class));
        }
        for (DatasetField field : List.of(ANSWERS, TAGS)) {
            assertThat(field.name(), DatasetFieldAttribute.column(Source.EMPTY, field).getClass(), equalTo(DatasetNestedAttribute.class));
        }
    }

    /** A column carries its field and is otherwise the reference a column of that name, type and nullability was before. */
    public void testColumnCarriesItsFieldAndPath() {
        Source source = new Source(1, 5, "id");
        for (DatasetField field : List.of(ID, ANSWERS, TAGS, DatasetField.value("name", DataType.KEYWORD, true))) {
            DatasetFieldAttribute column = DatasetFieldAttribute.column(source, field);
            assertSame(field, column.field());
            assertThat(column.fieldPath(), equalTo(field.name()));
            assertThat(column.name(), equalTo(field.name()));
            assertThat(column.dataType(), equalTo(field.dataType()));
            assertThat(column.nullable(), equalTo(DatasetFieldAttribute.nullability(field)));
            assertNull(column.qualifier());
            assertNull(column.valuesAnalyzer());
            assertFalse(column.synthetic());
            assertSame(source, column.source());
            assertThat(column.toString(), equalTo(reference(column).toString()));
        }
    }

    public void testNullabilityIsTheFields() {
        assertThat(DatasetFieldAttribute.nullability(ID), equalTo(Nullability.FALSE));
        assertThat(DatasetFieldAttribute.nullability(ID.withNullability(true)), equalTo(Nullability.TRUE));
        assertThat(DatasetFieldAttribute.nullability(ANSWERS), equalTo(Nullability.TRUE));
        assertThat(DatasetFieldAttribute.nullability(ANSWERS.withNullability(false)), equalTo(Nullability.FALSE));
    }

    /**
     * A rename or a copy of a value column is a plain reference, as one of an index's column is. A list or a map keeps its
     * field through it.
     */
    public void testAliasOfAValueColumnIsAPlainReference() {
        DatasetFieldAttribute id = DatasetFieldAttribute.column(Source.EMPTY, ID);
        assertNull(NestedAttribute.of(id));
        Alias alias = new Alias(Source.EMPTY, "x", id);
        Attribute renamed = alias.toAttribute();
        assertThat(renamed.getClass(), equalTo(ReferenceAttribute.class));
        assertThat(renamed, equalTo(new ReferenceAttribute(Source.EMPTY, null, "x", DataType.LONG, Nullability.FALSE, alias.id(), false)));

        Attribute list = new Alias(Source.EMPTY, "a", DatasetFieldAttribute.column(Source.EMPTY, ANSWERS)).toAttribute();
        assertThat(list.getClass(), equalTo(DatasetNestedAttribute.class));
        assertSame(ANSWERS, ((DatasetNestedAttribute) list).field());
        assertThat(((DatasetNestedAttribute) list).fieldPath(), equalTo("answers"));
    }

    /**
     * Every {@code withName}/{@code withId}/... helper routes through {@code clone}, whose signature does not include the
     * field: the result is still the column, so it keeps the class, the field and where the field is.
     */
    public void testCloneHelpersKeepTheFieldAndPath() {
        DatasetFieldAttribute id = DatasetFieldAttribute.column(Source.EMPTY, ID);
        for (Expression clone : List.<Expression>of(
            id.withName("renamed"),
            id.withId(new NameId()),
            id.withQualifier("q"),
            id.withNullability(Nullability.TRUE),
            id.withLocation(new Source(1, 1, "id")),
            id.canonical()
        )) {
            assertThat(clone.getClass(), equalTo(DatasetFieldAttribute.class));
            assertSame(ID, ((DatasetFieldAttribute) clone).field());
            assertThat(((DatasetFieldAttribute) clone).fieldPath(), equalTo("id"));
        }
        assertThat(id.withName("renamed").name(), equalTo("renamed"));
        assertEquals(id, id.withName("renamed").withName("id"));
    }

    public void testEqualsComparesFieldAndPath() {
        DatasetFieldAttribute id = DatasetFieldAttribute.column(Source.EMPTY, ID);
        Attribute same = id.withId(id.id());
        assertEquals(id, same);
        assertEquals(id.hashCode(), same.hashCode());

        // a field that differs only in what the attribute does not otherwise hold: its own name
        DatasetFieldAttribute otherField = new DatasetFieldAttribute(
            Source.EMPTY,
            null,
            "id",
            ID.withName("physical_id"),
            "id",
            Nullability.FALSE,
            id.id(),
            false
        );
        assertNotEquals(id, otherField);
        assertNotEquals(id.ignoreId(), otherField.ignoreId());
        assertTrue(id.semanticEquals(otherField));

        DatasetFieldAttribute otherPath = new DatasetFieldAttribute(
            Source.EMPTY,
            null,
            "id",
            ID,
            "items.id",
            Nullability.FALSE,
            id.id(),
            false
        );
        assertNotEquals(id, otherPath);
        assertNotEquals(id.ignoreId(), otherPath.ignoreId());
        assertTrue(id.semanticEquals(otherPath));
    }

    /** A column is not equal to the plain reference it is written as, and is the same column by id. */
    public void testNotEqualToItsPlainReference() {
        DatasetFieldAttribute id = DatasetFieldAttribute.column(Source.EMPTY, ID);
        assertNotEquals(id, reference(id));
        assertNotEquals(reference(id), id);
        assertTrue(id.semanticEquals(reference(id)));
        assertTrue(reference(id).semanticEquals(id));
        assertEquals(id.semanticHash(), reference(id).semanticHash());
    }

    /** A list as a value column and as the nested attribute are different classes, so they are not equal either. */
    public void testNotEqualToTheNestedAttributeOfTheSameField() {
        DatasetNestedAttribute nested = (DatasetNestedAttribute) DatasetFieldAttribute.column(Source.EMPTY, ANSWERS);
        DatasetFieldAttribute plain = new DatasetFieldAttribute(
            Source.EMPTY,
            null,
            "answers",
            ANSWERS,
            "answers",
            Nullability.TRUE,
            nested.id(),
            false
        );
        assertNotEquals(nested, plain);
        assertNotEquals(plain, nested);
    }

    public void testWithDataTypeIsRefused() {
        DatasetFieldAttribute id = DatasetFieldAttribute.column(Source.EMPTY, ID);
        Exception e = expectThrows(UnsupportedOperationException.class, () -> id.withDataType(DataType.KEYWORD));
        assertThat(e.getMessage(), equalTo("DatasetFieldAttribute obtains its type from the contained DatasetField."));
        expectThrows(UnsupportedOperationException.class, () -> id.withDataType(DataType.LONG));
    }

    /**
     * The output of a merge is no column of a dataset: a value column becomes a plain reference with the merge's id, whether
     * or not the merge keeps the fields of nested columns.
     */
    public void testMergeOutputOfAValueColumnIsAPlainReference() {
        NameId existingId = new NameId();
        Attribute existing = new ReferenceAttribute(Source.EMPTY, null, "id", DataType.LONG, Nullability.TRUE, existingId, false);
        DatasetFieldAttribute id = (DatasetFieldAttribute) DatasetFieldAttribute.column(Source.EMPTY, ID).withQualifier("q");
        for (boolean keepNestedFields : new boolean[] { true, false }) {
            Attribute merged = Expressions.toReferenceAttributesPreservingIds(List.of(id), List.of(existing), keepNestedFields).getFirst();
            assertThat(
                merged,
                equalTo(new ReferenceAttribute(Source.EMPTY, "q", "id", DataType.LONG, Nullability.FALSE, existingId, false))
            );
            Attribute fresh = Expressions.toReferenceAttributesPreservingIds(List.of(id), List.of(), keepNestedFields).getFirst();
            assertThat(fresh.getClass(), equalTo(ReferenceAttribute.class));
            assertNotEquals(id.id(), fresh.id());
        }
        // a list or a map is kept or not as the merge says
        DatasetFieldAttribute answers = DatasetFieldAttribute.column(Source.EMPTY, ANSWERS);
        Attribute kept = Expressions.toReferenceAttributesPreservingIds(List.of(answers), List.of(), true).getFirst();
        assertSame(ANSWERS, ((DatasetNestedAttribute) kept).field());
        Attribute dropped = Expressions.toReferenceAttributesPreservingIds(List.of(answers), List.of(), false).getFirst();
        assertThat(dropped.getClass(), equalTo(ReferenceAttribute.class));
    }
}
