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
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SortedMap;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;

/**
 * A {@link NestedAttribute} carries the field of its source. {@link DatasetFieldAttributeTests} covers a dataset's; these
 * use an index's, and what copies or rebuilds a column, which asks for the interface.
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
            new EsField("dims", DataType.OBJECT, Map.of("w", leaf("w", DataType.DOUBLE)), false, EsField.TimeSeriesFieldType.NONE),
            "note",
            new EsField(
                "note",
                DataType.TEXT,
                Map.of("keyword", leaf("keyword", DataType.KEYWORD)),
                false,
                EsField.TimeSeriesFieldType.NONE
            )
        ),
        false,
        EsField.TimeSeriesFieldType.NONE
    );

    private static EsField leaf(String name, DataType type) {
        return new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
    }

    private static IndexNestedReference attribute(EsField field) {
        return new IndexNestedReference(Source.EMPTY, null, field.name(), field, field.name(), Nullability.TRUE, null, false);
    }

    public void testHoldsTheFieldOfItsSource() {
        IndexNestedReference items = attribute(ITEMS);
        assertSame(ITEMS, items.field());
        assertThat(items.dataType(), equalTo(DataType.UNSUPPORTED));
        assertThat(items.field().children().get("qty").dataType(), equalTo(DataType.LONG));
    }

    /** {@code RENAME items AS i} and {@code EVAL i = items}: the column's new name does not rename its field. */
    public void testACopyCarriesTheField() {
        IndexNestedReference items = attribute(ITEMS);
        Attribute copy = new Alias(Source.EMPTY, "i", items).toAttribute();
        assertThat(copy.getClass(), equalTo(IndexNestedReference.class));
        assertThat(copy.name(), equalTo("i"));
        assertSame(ITEMS, ((NestedAttribute) copy).field());
        assertThat(((NestedAttribute) copy).field().name(), equalTo("items"));
    }

    /** A copy of a dataset's column stays the attribute of a dataset, so its commands read a {@link DatasetField} from it. */
    public void testACopyStaysTheAttributeOfItsSource() {
        DatasetField answers = DatasetField.list("answers", true, DatasetField.value("e", DataType.KEYWORD, true));
        DatasetFieldAttribute column = new DatasetFieldAttribute(
            Source.EMPTY,
            null,
            "answers",
            answers,
            "answers",
            Nullability.TRUE,
            null,
            false
        );
        Attribute copy = new Alias(Source.EMPTY, "a", column).toAttribute();
        assertThat(copy, instanceOf(DatasetFieldAttribute.class));
        assertSame(answers, ((DatasetFieldAttribute) copy).field());
    }

    public void testCloneHelpersKeepTheField() {
        IndexNestedReference items = attribute(ITEMS);
        assertSame(ITEMS, ((NestedAttribute) items.withName("renamed")).field());
        assertSame(ITEMS, ((NestedAttribute) items.withId(new NameId())).field());
        assertSame(ITEMS, ((NestedAttribute) items.withQualifier("q")).field());
        assertSame(ITEMS, ((NestedAttribute) items.withNullability(Nullability.FALSE)).field());
    }

    /** The output of a merge with one branch keeps the field; with several it is a plain reference, whatever the source. */
    public void testMergeOutputKeepsTheFieldOfOneBranchOnly() {
        IndexNestedReference items = attribute(ITEMS);
        Attribute kept = Expressions.toReferenceAttributesPreservingIds(List.of(items), List.of(), true).getFirst();
        assertSame(ITEMS, ((NestedAttribute) kept).field());
        Attribute dropped = Expressions.toReferenceAttributesPreservingIds(List.of(items), List.of(), false).getFirst();
        assertThat(dropped.getClass(), equalTo(ReferenceAttribute.class));
        assertThat(dropped.name(), equalTo("items"));
    }

    public void testEqualsComparesTheField() {
        IndexNestedReference items = attribute(ITEMS);
        EsField other = new EsField("items", DataType.UNSUPPORTED, Map.of(), false, EsField.TimeSeriesFieldType.NONE);
        assertEquals(items, items.withId(items.id()));
        assertNotEquals(items, new IndexNestedReference(Source.EMPTY, null, "items", other, "items", Nullability.TRUE, items.id(), false));
        // the same field at another place in the source is another column
        assertNotEquals(
            items,
            new IndexNestedReference(Source.EMPTY, null, "items", ITEMS, "orders.items", Nullability.TRUE, items.id(), false)
        );
    }

    public void testWithDataTypeIsRefused() {
        Exception e = expectThrows(UnsupportedOperationException.class, () -> attribute(ITEMS).withDataType(DataType.KEYWORD));
        assertThat(e.getMessage(), equalTo("IndexNestedReference obtains its type from the contained EsField."));
    }

    /**
     * The children are the fields of one nested object, named after the column and typed by the mapping. An object is walked
     * into. A renamed column names its children after its new name, and still knows where its field is in the index.
     */
    public void testChildrenAreTheFieldsOfOneNestedObject() {
        NestedAttribute renamed = (NestedAttribute) new Alias(Source.EMPTY, "i", attribute(ITEMS)).toAttribute();
        assertThat(renamed.sourcePath(), equalTo("items"));

        SortedMap<String, List<Attribute>> children = renamed.children(Source.EMPTY);
        assertThat(children.keySet(), contains("dims.w", "note", "note.keyword", "qty", "sku"));
        Attribute qty = children.get("qty").getFirst();
        assertThat(qty.getClass(), equalTo(ReferenceAttribute.class));
        assertThat(qty.name(), equalTo("i.qty"));
        assertThat(qty.dataType(), equalTo(DataType.LONG));
        assertThat(children.get("dims.w").getFirst().name(), equalTo("i.dims.w"));
        // a text field gives its keyword too
        Attribute keyword = children.get("note.keyword").getFirst();
        assertThat(keyword.name(), equalTo("i.note.keyword"));
        assertThat(keyword.dataType(), equalTo(DataType.KEYWORD));
    }

    /** The children of a nested object below an object are named after the column, whatever its place in the index. */
    public void testChildrenOfANestedObjectBelowAnObject() {
        IndexNestedReference items = new IndexNestedReference(
            Source.EMPTY,
            null,
            "o",
            ITEMS,
            "orders.items",
            Nullability.TRUE,
            null,
            false
        );
        assertThat(items.children(Source.EMPTY).get("qty").getFirst().name(), equalTo("o.qty"));
        assertThat(items.sourcePath(), equalTo("orders.items"));
    }

    /** A child is built as a column of an index is: a small number is widened, and an unsupported type says so. */
    public void testChildrenAreWidenedAndUnsupportedOnesSaySo() {
        EsField field = new EsField(
            "items",
            DataType.UNSUPPORTED,
            Map.of("n", leaf("n", DataType.SHORT), "shape", new UnsupportedEsField("shape", List.of("some_type"))),
            false,
            EsField.TimeSeriesFieldType.NONE
        );
        SortedMap<String, List<Attribute>> children = attribute(field).children(Source.EMPTY);
        assertThat(children.get("n").getFirst().dataType(), equalTo(DataType.INTEGER));
        assertThat(children.get("shape").getFirst(), instanceOf(UnsupportedAttribute.class));
        UnsupportedAttribute shape = (UnsupportedAttribute) children.get("shape").getFirst();
        assertThat(shape.name(), equalTo("items.shape"));
        assertTrue(shape.isAlwaysNull());
    }

    /** The path of a child is the key it is mapped under, also where the field's own name is something else. */
    public void testChildrenAreNamedByTheKeysOfTheMapping() {
        EsField field = new EsField(
            "items",
            DataType.UNSUPPORTED,
            Map.of("qty", leaf("items.qty", DataType.LONG)),
            false,
            EsField.TimeSeriesFieldType.NONE
        );
        SortedMap<String, List<Attribute>> children = attribute(field).children(Source.EMPTY);
        assertThat(children.keySet(), contains("qty"));
        assertThat(children.get("qty").getFirst().name(), equalTo("items.qty"));
    }

    /** A field without properties is a column with nothing below it, and a name the mapping gives no field is skipped. */
    public void testChildrenWithoutPropertiesAndNamesWithoutAField() {
        Map<String, EsField> mapping = new HashMap<>();
        mapping.put("qty", new EsField("qty", DataType.LONG, null, true, EsField.TimeSeriesFieldType.NONE));
        mapping.put("gone", null);
        EsField field = new EsField("items", DataType.UNSUPPORTED, mapping, false, EsField.TimeSeriesFieldType.NONE);
        assertThat(attribute(field).children(Source.EMPTY).keySet(), contains("qty"));
    }

    /** The type of a child is asked of the column, by the child's path, and is the same before and after a rename. */
    public void testChildType() {
        IndexNestedReference items = attribute(ITEMS);
        NestedAttribute renamed = (NestedAttribute) new Alias(Source.EMPTY, "i", items).toAttribute();
        for (NestedAttribute column : List.of(items, renamed)) {
            assertThat(column.childType("qty"), equalTo(DataType.LONG));
            assertThat(column.childType("sku"), equalTo(DataType.KEYWORD));
            assertThat(column.childType("dims.w"), equalTo(DataType.DOUBLE));
            assertThat(column.childType("note.keyword"), equalTo(DataType.KEYWORD));
            // an object is not a child that can be read, and neither is a name the mapping does not have
            assertNull(column.childType("dims"));
            assertNull(column.childType("nope"));
        }
    }

    public void testChildTypeOfAnUnsupportedField() {
        EsField field = new EsField(
            "items",
            DataType.UNSUPPORTED,
            Map.of("shape", new UnsupportedEsField("shape", List.of("some_type"))),
            false,
            EsField.TimeSeriesFieldType.NONE
        );
        assertThat(attribute(field).childType("shape"), equalTo(DataType.UNSUPPORTED));
    }
}
