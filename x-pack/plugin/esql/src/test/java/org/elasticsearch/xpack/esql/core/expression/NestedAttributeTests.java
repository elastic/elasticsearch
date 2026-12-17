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
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.List;
import java.util.Map;
import java.util.SortedMap;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

/**
 * A {@link NestedAttribute} carries the field of its source. {@link DatasetFieldAttributeTests} covers a dataset's; these
 * use an index's, and what copies or rebuilds a column, which asks for the base class.
 */
public class NestedAttributeTests extends ESTestCase {

    /** The field of an index: the parent of nested objects, with the fields of one object below it. */
    private static final EsField ITEMS = new EsField(
        "items",
        DataType.UNSUPPORTED,
        Map.of(
            "sku",
            leaf("sku", DataType.KEYWORD),
            "qty",
            leaf("qty", DataType.LONG),
            "dims",
            new EsField("dims", DataType.OBJECT, Map.of("w", leaf("w", DataType.DOUBLE)), false, EsField.TimeSeriesFieldType.NONE)
        ),
        false,
        EsField.TimeSeriesFieldType.NONE
    );

    private static EsField leaf(String name, DataType type) {
        return new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
    }

    private static NestedAttribute attribute(EsField field) {
        return new IndexNestedAttribute(Source.EMPTY, null, field.name(), field, Nullability.TRUE, null, false);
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
        assertThat(copy.getClass(), equalTo(IndexNestedAttribute.class));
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
        EsField other = new EsField("items", DataType.UNSUPPORTED, Map.of(), false, EsField.TimeSeriesFieldType.NONE);
        assertEquals(items, items.withId(items.id()));
        assertNotEquals(items, new IndexNestedAttribute(Source.EMPTY, null, "items", other, Nullability.TRUE, items.id(), false));
    }

    public void testWithDataTypeIsRefused() {
        Exception e = expectThrows(UnsupportedOperationException.class, () -> attribute(ITEMS).withDataType(DataType.KEYWORD));
        assertThat(e.getMessage(), equalTo("IndexNestedAttribute obtains its type from the contained EsField."));
    }

    /**
     * The children are the fields of one nested object, named after the column and holding the field a shard loads. An
     * object is walked into. A renamed column still reads from where its field is in the index.
     */
    public void testChildrenAreTheFieldsOfOneNestedObject() {
        NestedAttribute renamed = (NestedAttribute) new Alias(Source.EMPTY, "i", attribute(ITEMS)).toAttribute();
        assertThat(renamed.sourcePath(), equalTo("items"));

        SortedMap<String, List<Attribute>> children = renamed.children(Source.EMPTY);
        assertThat(children.keySet(), contains("dims.w", "qty", "sku"));
        FieldAttribute qty = (FieldAttribute) children.get("qty").getFirst();
        assertThat(qty.name(), equalTo("i.qty"));
        assertThat(qty.dataType(), equalTo(DataType.LONG));
        assertSame(ITEMS.children().get("qty"), qty.field());
        assertThat(children.get("dims.w").getFirst().name(), equalTo("i.dims.w"));
    }

    /** {@code EVAL i = o.items}: a copy of the mapped parent is the attribute of the index, with the parent's path. */
    public void testACopyOfTheMappedParentCarriesItsFieldAndPath() {
        EsField items = new NestedEsField(
            new EsField("items", DataType.NESTED, Map.of(), false, EsField.TimeSeriesFieldType.NONE),
            Map.of("sku", leaf("sku", DataType.KEYWORD))
        );
        Attribute copy = new Alias(Source.EMPTY, "i", new FieldAttribute(Source.EMPTY, "o", null, "o.items", items, false)).toAttribute();
        assertThat(copy, instanceOf(IndexNestedAttribute.class));
        assertThat(((NestedAttribute) copy).sourcePath(), equalTo("o.items"));
        assertThat(((NestedAttribute) copy).field(), sameInstance(items));
        assertThat(copy.dataType(), equalTo(DataType.NESTED));
        Attribute copyOfCopy = new Alias(Source.EMPTY, "j", copy).toAttribute();
        assertThat(((NestedAttribute) copyOfCopy).sourcePath(), equalTo("o.items"));
        assertThat(((NestedAttribute) copyOfCopy).children(Source.EMPTY).get("sku").getFirst().name(), equalTo("j.sku"));
    }

    /** The properties of a mapped parent are the fields of the parent documents named under it, such as runtime fields. */
    public void testTheChildrenOfAMappedParentAreNotItsProperties() {
        EsField items = new NestedEsField(
            new EsField("items", DataType.NESTED, Map.of("calc", leaf("calc", DataType.LONG)), false, EsField.TimeSeriesFieldType.NONE),
            Map.of("sku", leaf("sku", DataType.KEYWORD))
        );
        NestedAttribute copy = (NestedAttribute) new Alias(
            Source.EMPTY,
            "i",
            new FieldAttribute(Source.EMPTY, null, null, "items", items, false)
        ).toAttribute();
        assertThat(copy.children(Source.EMPTY).keySet(), contains("sku"));
    }

    public void testACopyOfAnotherColumnCarriesNoField() {
        FieldAttribute id = new FieldAttribute(Source.EMPTY, null, null, "id", leaf("id", DataType.KEYWORD), false);
        assertThat(new Alias(Source.EMPTY, "o", id).toAttribute(), not(instanceOf(NestedAttribute.class)));
    }
}
