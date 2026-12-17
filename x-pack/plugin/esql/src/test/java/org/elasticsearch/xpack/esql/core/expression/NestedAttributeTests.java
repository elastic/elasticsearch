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
import org.elasticsearch.xpack.esql.core.type.SchemaField;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

/**
 * A {@link NestedAttribute} carries the field of any source. {@link DatasetFieldAttributeTests} covers a dataset's; these
 * use a field class of their own, as another source would have.
 */
public class NestedAttributeTests extends ESTestCase {

    /** The field of a source that is not a dataset: the parent of nested objects, with the fields of one object. */
    private record ParentField(String name, DataType dataType, boolean nullable, Map<String, ParentField> children)
        implements
            SchemaField<ParentField> {}

    private static final ParentField ITEMS = new ParentField(
        "items",
        DataType.UNSUPPORTED,
        true,
        Map.of(
            "sku",
            new ParentField("sku", DataType.KEYWORD, true, Map.of()),
            "qty",
            new ParentField("qty", DataType.LONG, true, Map.of())
        )
    );

    private static NestedAttribute attribute(SchemaField<?> field) {
        return new NestedAttribute(Source.EMPTY, null, field.name(), field, Nullability.TRUE, null, false);
    }

    public void testHoldsTheFieldOfItsSource() {
        NestedAttribute items = attribute(ITEMS);
        assertSame(ITEMS, items.field());
        assertThat(items.dataType(), equalTo(DataType.UNSUPPORTED));
        assertThat(items.field().children().get("qty").dataType(), equalTo(DataType.LONG));
    }

    /** {@code RENAME items AS i} and {@code EVAL i = items}: the column's new name does not rename its field. */
    public void testACopyCarriesTheField() {
        NestedAttribute items = attribute(ITEMS);
        Attribute copy = new Alias(Source.EMPTY, "i", items).toAttribute();
        assertThat(copy.getClass(), equalTo(NestedAttribute.class));
        assertThat(copy.name(), equalTo("i"));
        assertSame(ITEMS, ((NestedAttribute) copy).field());
        assertThat(((NestedAttribute) copy).field().name(), equalTo("items"));
    }

    /** A copy of a dataset's column stays the attribute of a dataset, so its commands read a {@link DatasetField} from it. */
    public void testACopyStaysTheAttributeOfItsSource() {
        DatasetField answers = DatasetField.list("answers", true, DatasetField.value("e", DataType.KEYWORD, true));
        NestedAttribute column = new DatasetFieldAttribute(Source.EMPTY, null, "answers", answers, Nullability.TRUE, null, false);
        Attribute copy = new Alias(Source.EMPTY, "a", column).toAttribute();
        assertThat(copy, instanceOf(DatasetFieldAttribute.class));
        assertSame(answers, ((DatasetFieldAttribute) copy).field());
    }

    public void testCloneHelpersKeepTheField() {
        NestedAttribute items = attribute(ITEMS);
        assertSame(ITEMS, ((NestedAttribute) items.withName("renamed")).field());
        assertSame(ITEMS, ((NestedAttribute) items.withId(new NameId())).field());
        assertSame(ITEMS, ((NestedAttribute) items.withQualifier("q")).field());
        assertSame(ITEMS, ((NestedAttribute) items.withNullability(Nullability.FALSE)).field());
    }

    /** The output of a merge with one branch keeps the field; with several it is a plain reference, whatever the source. */
    public void testMergeOutputKeepsTheFieldOfOneBranchOnly() {
        NestedAttribute items = attribute(ITEMS);
        Attribute kept = Expressions.toReferenceAttributesPreservingIds(List.of(items), List.of(), true).getFirst();
        assertSame(ITEMS, ((NestedAttribute) kept).field());
        Attribute dropped = Expressions.toReferenceAttributesPreservingIds(List.of(items), List.of(), false).getFirst();
        assertThat(dropped.getClass(), equalTo(ReferenceAttribute.class));
        assertThat(dropped.name(), equalTo("items"));
    }

    public void testEqualsComparesTheField() {
        NestedAttribute items = attribute(ITEMS);
        ParentField other = new ParentField("items", DataType.UNSUPPORTED, true, Map.of());
        assertEquals(items, items.withId(items.id()));
        assertNotEquals(items, new NestedAttribute(Source.EMPTY, null, "items", other, Nullability.TRUE, items.id(), false));
    }

    public void testWithDataTypeIsRefused() {
        Exception e = expectThrows(UnsupportedOperationException.class, () -> attribute(ITEMS).withDataType(DataType.KEYWORD));
        assertThat(e.getMessage(), equalTo("NestedAttribute obtains its type from the contained ParentField."));
    }
}
