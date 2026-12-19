/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.core.expression;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.ChildTypes;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.InvalidMappedField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ListDatasetField;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.MapLike;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.startsWith;

/**
 * A {@link NestedAttribute} carries the field of its source. {@link DatasetNestedAttributeTests} covers a dataset's; these
 * use an index's, and what copies or rebuilds a column, which asks for the interface.
 */
public class NestedAttributeTests extends ESTestCase {

    /** The field of an index: the parent of nested objects, with the fields of one object below it. */
    private static final NestedEsField ITEMS = nested(
        Map.of(
            "sku",
            value("sku", DataType.KEYWORD),
            "qty",
            value("qty", DataType.LONG),
            "dims",
            new EsField("dims", DataType.OBJECT, Map.of("w", value("w", DataType.DOUBLE)), false, EsField.TimeSeriesFieldType.NONE),
            "note",
            new EsField(
                "note",
                DataType.TEXT,
                Map.of("keyword", value("keyword", DataType.KEYWORD)),
                false,
                EsField.TimeSeriesFieldType.NONE
            )
        )
    );

    /** The parent of nested objects, with the fields of one object. */
    private static NestedEsField nested(Map<String, EsField> nestedFields) {
        return new NestedEsField(new EsField("items", DataType.NESTED, Map.of(), false, EsField.TimeSeriesFieldType.NONE), nestedFields);
    }

    private static EsField value(String name, DataType type) {
        return new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
    }

    private static IndexNestedAttribute attribute(NestedEsField field) {
        return new IndexNestedAttribute(Source.EMPTY, null, field.name(), field, field.name(), Nullability.TRUE, null, false);
    }

    public void testHoldsTheFieldOfItsSource() {
        IndexNestedAttribute items = attribute(ITEMS);
        assertSame(ITEMS, items.field());
        assertThat(items.dataType(), equalTo(DataType.NESTED));
        assertThat(items.field().children().get("qty").dataType(), equalTo(DataType.LONG));
    }

    /** {@code RENAME items AS i} and {@code EVAL i = items}: the column's new name does not rename its field. */
    public void testACopyCarriesTheField() {
        IndexNestedAttribute items = attribute(ITEMS);
        Attribute copy = new Alias(Source.EMPTY, "i", items).toAttribute();
        assertThat(copy.getClass(), equalTo(IndexNestedAttribute.class));
        assertThat(copy.name(), equalTo("i"));
        assertSame(ITEMS, ((NestedAttribute<?>) copy).field());
        assertThat(((NestedAttribute<?>) copy).field().name(), equalTo("items"));
    }

    /** A copy of a dataset's column stays the attribute of a dataset, so its commands read a {@link DatasetField} from it. */
    public void testACopyStaysTheAttributeOfItsSource() {
        ListDatasetField answers = DatasetField.list("answers", true, DatasetField.value("e", DataType.KEYWORD, true));
        DatasetNestedAttribute column = new DatasetNestedAttribute(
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
        assertThat(copy, instanceOf(DatasetNestedAttribute.class));
        assertSame(answers, ((DatasetNestedAttribute) copy).field());
    }

    public void testCloneHelpersKeepTheField() {
        IndexNestedAttribute items = attribute(ITEMS);
        assertSame(ITEMS, ((NestedAttribute<?>) items.withName("renamed")).field());
        assertSame(ITEMS, ((NestedAttribute<?>) items.withId(new NameId())).field());
        assertSame(ITEMS, ((NestedAttribute<?>) items.withQualifier("q")).field());
        assertSame(ITEMS, ((NestedAttribute<?>) items.withNullability(Nullability.FALSE)).field());
    }

    /** The output of a merge with one branch keeps the field; with several it is a plain reference, whatever the source. */
    public void testMergeOutputKeepsTheFieldOfOneBranchOnly() {
        IndexNestedAttribute items = attribute(ITEMS);
        Attribute kept = Expressions.toReferenceAttributesPreservingIds(List.of(items), List.of(), true).getFirst();
        assertSame(ITEMS, ((NestedAttribute<?>) kept).field());
        Attribute dropped = Expressions.toReferenceAttributesPreservingIds(List.of(items), List.of(), false).getFirst();
        assertThat(dropped.getClass(), equalTo(ReferenceAttribute.class));
        assertThat(dropped.name(), equalTo("items"));
    }

    public void testEqualsComparesTheField() {
        IndexNestedAttribute items = attribute(ITEMS);
        NestedEsField other = nested(Map.of());
        assertEquals(items, items.withId(items.id()));
        assertNotEquals(items, new IndexNestedAttribute(Source.EMPTY, null, "items", other, "items", Nullability.TRUE, items.id(), false));
        // the same field at another place in the source is another column
        assertNotEquals(
            items,
            new IndexNestedAttribute(Source.EMPTY, null, "items", ITEMS, "orders.items", Nullability.TRUE, items.id(), false)
        );
    }

    public void testWithDataTypeIsRefused() {
        Exception e = expectThrows(UnsupportedOperationException.class, () -> attribute(ITEMS).withDataType(DataType.KEYWORD));
        assertThat(e.getMessage(), equalTo("IndexNestedAttribute obtains its type from the contained NestedEsField."));
    }

    /**
     * The children are the fields of one nested object, named after the column and typed by the mapping. An object is walked
     * into. A renamed column names its children after its new name, and still knows where its field is in the index.
     */
    public void testChildrenAreTheFieldsOfOneNestedObject() {
        NestedAttribute<?> renamed = (NestedAttribute<?>) new Alias(Source.EMPTY, "i", attribute(ITEMS)).toAttribute();
        assertThat(renamed.fieldPath(), equalTo("items"));

        SortedMap<String, Attribute> children = renamed.children(Source.EMPTY);
        assertThat(children.keySet(), contains("dims.w", "note", "note.keyword", "qty", "sku"));
        Attribute qty = children.get("qty");
        assertThat(qty.getClass(), equalTo(ReferenceAttribute.class));
        assertThat(qty.name(), equalTo("i.qty"));
        assertThat(qty.dataType(), equalTo(DataType.LONG));
        assertThat(children.get("dims.w").name(), equalTo("i.dims.w"));
        // a text field gives its keyword too
        Attribute keyword = children.get("note.keyword");
        assertThat(keyword.name(), equalTo("i.note.keyword"));
        assertThat(keyword.dataType(), equalTo(DataType.KEYWORD));
    }

    /** The children of a nested object below an object are named after the column, whatever its place in the index. */
    public void testChildrenOfANestedObjectBelowAnObject() {
        IndexNestedAttribute items = new IndexNestedAttribute(
            Source.EMPTY,
            null,
            "o",
            ITEMS,
            "orders.items",
            Nullability.TRUE,
            null,
            false
        );
        assertThat(items.children(Source.EMPTY).get("qty").name(), equalTo("o.qty"));
        assertThat(items.fieldPath(), equalTo("orders.items"));
    }

    /** A child is built as a column of an index is: a small number is widened, and an unsupported type says so. */
    public void testChildrenAreWidenedAndUnsupportedOnesSaySo() {
        NestedEsField field = nested(
            Map.of("n", value("n", DataType.SHORT), "shape", new UnsupportedEsField("shape", List.of("some_type")))
        );
        SortedMap<String, Attribute> children = attribute(field).children(Source.EMPTY);
        assertThat(children.get("n").dataType(), equalTo(DataType.INTEGER));
        assertThat(children.get("shape"), instanceOf(UnsupportedAttribute.class));
        UnsupportedAttribute shape = (UnsupportedAttribute) children.get("shape");
        assertThat(shape.name(), equalTo("items.shape"));
        assertTrue(shape.isAlwaysNull());
    }

    /** The path of a child is the key it is mapped under, also where the field's own name is something else. */
    public void testChildrenAreNamedByTheKeysOfTheMapping() {
        NestedEsField field = nested(Map.of("qty", value("items.qty", DataType.LONG)));
        SortedMap<String, Attribute> children = attribute(field).children(Source.EMPTY);
        assertThat(children.keySet(), contains("qty"));
        assertThat(children.get("qty").name(), equalTo("items.qty"));
    }

    /** A field without properties is a column with nothing below it, and a name the mapping gives no field is skipped. */
    public void testChildrenWithoutPropertiesAndNamesWithoutAField() {
        Map<String, EsField> mapping = new HashMap<>();
        mapping.put("qty", new EsField("qty", DataType.LONG, null, true, EsField.TimeSeriesFieldType.NONE));
        mapping.put("gone", null);
        NestedEsField field = nested(mapping);
        assertThat(attribute(field).children(Source.EMPTY).keySet(), contains("qty"));
    }

    /**
     * The type of a child is asked in one place, by the child's path, and the field answers. It is the same before and after
     * a rename, and is the type of the attribute that stands for the child.
     */
    public void testChildType() {
        IndexNestedAttribute items = attribute(ITEMS);
        Attribute renamed = new Alias(Source.EMPTY, "i", items).toAttribute();
        for (Attribute column : List.of(items, renamed)) {
            ChildTypes schema = MapLike.childTypesOf(column);
            assertSame(ITEMS, schema);
            assertThat(schema.childType("qty"), equalTo(DataType.LONG));
            assertThat(schema.childType("sku"), equalTo(DataType.KEYWORD));
            assertThat(schema.childType("dims.w"), equalTo(DataType.DOUBLE));
            assertThat(schema.childType("note.keyword"), equalTo(DataType.KEYWORD));
            // an object is not a child that can be read, and neither is a name the mapping does not have
            assertNull(schema.childType("dims"));
            assertNull(schema.childType("nope"));
        }
        items.children(Source.EMPTY).forEach((path, child) -> assertThat(path, ITEMS.childType(path), equalTo(child.dataType())));
    }

    public void testChildTypeOfAnUnsupportedField() {
        NestedEsField field = nested(
            Map.of("n", value("n", DataType.SHORT), "shape", new UnsupportedEsField("shape", List.of("some_type")))
        );
        assertThat(field.childType("shape"), equalTo(DataType.UNSUPPORTED));
        assertThat(field.childType("n"), equalTo(DataType.INTEGER));
        attribute(field).children(Source.EMPTY)
            .forEach((path, child) -> assertThat(path, field.childType(path), equalTo(child.dataType())));
    }

    /**
     * The parent of nested objects as a relation gives it is a field attribute whose field says what is below it. A rename, a
     * copy and the output of a merge with one branch give a reference that carries the field, at its full name in the index.
     */
    public void testTheParentARelationGivesIsAFieldAttribute() {
        FieldAttribute parent = new FieldAttribute(Source.EMPTY, "orders", null, "orders.items", ITEMS);
        assertSame(ITEMS, MapLike.childTypesOf(parent));

        NestedAttribute<?> view = NestedAttribute.of(parent);
        assertThat(view.getClass(), equalTo(IndexNestedAttribute.class));
        assertSame(ITEMS, view.field());
        assertThat(view.fieldPath(), equalTo("orders.items"));
        assertThat(((Attribute) view).id(), equalTo(parent.id()));
        assertThat(view.children(Source.EMPTY).get("qty").name(), equalTo("orders.items.qty"));

        Attribute renamed = new Alias(Source.EMPTY, "i", parent).toAttribute();
        assertThat(renamed.getClass(), equalTo(IndexNestedAttribute.class));
        assertThat(((IndexNestedAttribute) renamed).fieldPath(), equalTo("orders.items"));
        assertThat(((IndexNestedAttribute) renamed).children(Source.EMPTY).get("qty").name(), equalTo("i.qty"));

        Attribute merged = Expressions.toReferenceAttributesPreservingIds(List.of(parent), List.of(), true).getFirst();
        assertThat(merged.getClass(), equalTo(IndexNestedAttribute.class));
        assertSame(ITEMS, ((IndexNestedAttribute) merged).field());
        Attribute dropped = Expressions.toReferenceAttributesPreservingIds(List.of(parent), List.of(), false).getFirst();
        assertThat(dropped.getClass(), equalTo(ReferenceAttribute.class));
    }

    /** A column that is no nested column has no nested view, and its children are asked of its type. */
    public void testAColumnThatIsNotNested() {
        FieldAttribute keyword = new FieldAttribute(Source.EMPTY, "k", value("k", DataType.KEYWORD));
        assertNull(NestedAttribute.of(keyword));
        assertNull(MapLike.childTypesOf(keyword));
        assertThat(new Alias(Source.EMPTY, "x", keyword).toAttribute().getClass(), equalTo(ReferenceAttribute.class));

        FieldAttribute flattened = new FieldAttribute(Source.EMPTY, "f", value("f", DataType.FLATTENED));
        assertNull(NestedAttribute.of(flattened));
        assertSame(MapLike.of(DataType.FLATTENED), MapLike.childTypesOf(flattened));
        assertThat(MapLike.childTypesOf(flattened).childType("any.key"), equalTo(DataType.KEYWORD));
        // an expression that is no column is asked by its type
        assertSame(MapLike.of(DataType.FLATTENED), MapLike.childTypesOf(new Alias(Source.EMPTY, "x", flattened)));
        assertNull(MapLike.childTypesOf(new Alias(Source.EMPTY, "x", keyword)));
    }

    /**
     * A nested object below another is one child, which is a nested column itself. What is below it is its own, and its
     * properties are not children of the outer one.
     */
    public void testANestedObjectBelowAnother() {
        NestedEsField parts = new NestedEsField(
            new EsField("parts", DataType.NESTED, Map.of("stray", value("stray", DataType.LONG)), false, EsField.TimeSeriesFieldType.NONE),
            Map.of("id", value("id", DataType.KEYWORD))
        );
        NestedEsField field = nested(Map.of("qty", value("qty", DataType.LONG), "parts", parts));
        IndexNestedAttribute items = attribute(field);
        assertThat(items.childFields().keySet(), contains("parts", "qty"));
        assertSame(parts, items.childField("parts"));
        assertThat(field.childType("parts"), equalTo(DataType.NESTED));
        assertNull(items.childField("parts.id"));
        assertNull(items.childField("parts.stray"));

        SortedMap<String, Attribute> children = items.children(Source.EMPTY);
        assertThat(children.keySet(), contains("parts", "qty"));
        Attribute child = children.get("parts");
        assertThat(child.getClass(), equalTo(IndexNestedAttribute.class));
        IndexNestedAttribute inner = (IndexNestedAttribute) child;
        assertThat(inner.name(), equalTo("items.parts"));
        assertThat(inner.fieldPath(), equalTo("items.parts"));
        assertTrue(inner.isExpandable());
        assertThat(inner.children(Source.EMPTY).keySet(), contains("id"));
        // the type asked of the field is the type of the attribute, for every child
        children.forEach((path, attribute) -> assertThat(path, field.childType(path), equalTo(attribute.dataType())));
        assertThat(inner.children(Source.EMPTY).get("id").name(), equalTo("items.parts.id"));
    }

    /** The nested view of a parent keeps its qualifier, nullability, id and whether it is synthetic, and is at the field's path. */
    public void testTheNestedViewKeepsWhatTheParentHas() {
        NameId id = new NameId();
        FieldAttribute parent = new FieldAttribute(Source.EMPTY, "orders", "q", "$$hidden", ITEMS, Nullability.FALSE, id, true);
        IndexNestedAttribute view = (IndexNestedAttribute) NestedAttribute.of(parent);
        assertThat(view.name(), equalTo("$$hidden"));
        assertThat(view.qualifier(), equalTo("q"));
        assertThat(view.nullable(), equalTo(Nullability.FALSE));
        assertThat(view.id(), equalTo(id));
        assertTrue(view.synthetic());
        assertThat(view.fieldPath(), equalTo("orders.items"));
        assertSame(ITEMS, view.childTypes());
    }

    /**
     * A child whose type conflicts across indices stays a field attribute that holds the conflicting field, as an index's
     * column of it does. Used without a cast, it is reported with the types. It has the name of what holds its field in the
     * index, for a column the query renamed and for one it did not. That name and the field's own are what a synthetic
     * attribute takes its field name from, and the attribute a cast makes is one, with the same parent name.
     */
    public void testAChildWithConflictingTypesKeepsItsFieldAndWhereItIs() {
        InvalidMappedField conflict = new InvalidMappedField("v", Map.of("keyword", Set.of("a"), "long", Set.of("b")));
        InvalidMappedField below = new InvalidMappedField("w", Map.of("keyword", Set.of("a"), "long", Set.of("b")));
        EsField dims = new EsField("dims", DataType.OBJECT, Map.of("w", below), false, EsField.TimeSeriesFieldType.NONE);
        InvalidMappedField dotted = new InvalidMappedField("a.b", Map.of("keyword", Set.of("a"), "long", Set.of("b")));
        NestedEsField field = nested(Map.of("v", conflict, "dims", dims, "a.b", dotted));
        IndexNestedAttribute items = new IndexNestedAttribute(
            Source.EMPTY,
            null,
            "i",
            field,
            "orders.items",
            Nullability.TRUE,
            null,
            false
        );

        FieldAttribute child = (FieldAttribute) items.children(Source.EMPTY).get("v");
        assertThat(child.getClass(), equalTo(FieldAttribute.class));
        assertThat(child.name(), equalTo("i.v"));
        assertSame(conflict, child.field());
        assertTrue(child.hasTypeConflicts());
        assertThat(field.childType("v"), equalTo(child.dataType()));
        assertThat(child.parentName(), equalTo("orders.items"));
        // A known gap: before a cast, the child of a renamed column names its field by the column's new name, which is no
        // field of the index. The planning of the read has to take the field from the column's field path and the child's
        assertThat(child.fieldName().string(), equalTo("i.v"));
        assertThat(((FieldAttribute) items.children(Source.EMPTY).get("dims.w")).parentName(), equalTo("orders.items.dims"));
        // A field of the nested object itself whose name holds a dot: the nested object holds it, and no "orders.items.a" does,
        // which is what cutting its path at the last dot would name.
        FieldAttribute dottedChild = (FieldAttribute) items.children(Source.EMPTY).get("a.b");
        assertSame(dotted, dottedChild.field());
        assertThat(dottedChild.parentName(), equalTo("orders.items"));
        // the same child of the column under its own name in the index
        IndexNestedAttribute unrenamed = new IndexNestedAttribute(
            Source.EMPTY,
            null,
            "orders.items",
            field,
            "orders.items",
            Nullability.TRUE,
            null,
            false
        );
        FieldAttribute sameChild = (FieldAttribute) unrenamed.children(Source.EMPTY).get("v");
        assertThat(sameChild.name(), equalTo("orders.items.v"));
        assertThat(sameChild.parentName(), equalTo("orders.items"));
        // a synthetic attribute with that parent name, as a cast makes, names the field by it
        FieldAttribute converted = new FieldAttribute(Source.EMPTY, child.parentName(), null, "$$i.v$converted", conflict, true);
        assertThat(converted.fieldName().string(), equalTo("orders.items.v"));

        UnsupportedAttribute flagged = (UnsupportedAttribute) child.flagTypeConflicts();
        assertThat(flagged.field().getOriginalTypes(), containsInAnyOrder("keyword", "long"));
        assertThat(flagged.unresolvedMessage(), startsWith("Cannot use field [i.v] due to ambiguities being mapped as"));
    }

    /** The child fields are collected once, and what is given cannot be changed. */
    public void testChildFieldsAreCollectedOnce() {
        IndexNestedAttribute items = attribute(ITEMS);
        assertSame(items.childFields(), items.childFields());
        assertSame(ITEMS.childFields(), ITEMS.childFields());
        expectThrows(UnsupportedOperationException.class, () -> items.childFields().clear());
        expectThrows(UnsupportedOperationException.class, () -> ITEMS.childFields().clear());
    }

    /** The plain reference a merge of several branches gives keeps what the column has but the field. */
    public void testMergeOutputOfSeveralBranchesKeepsTheRest() {
        NameId id = new NameId();
        IndexNestedAttribute items = new IndexNestedAttribute(Source.EMPTY, "q", "i", ITEMS, "items", Nullability.FALSE, null, true);
        Attribute existing = new ReferenceAttribute(Source.EMPTY, null, "i", DataType.UNSUPPORTED, Nullability.TRUE, id, false);
        Attribute dropped = Expressions.toReferenceAttributesPreservingIds(List.of(items), List.of(existing), false).getFirst();
        assertThat(dropped.getClass(), equalTo(ReferenceAttribute.class));
        assertThat(dropped.qualifier(), equalTo("q"));
        assertThat(dropped.name(), equalTo("i"));
        assertThat(dropped.nullable(), equalTo(Nullability.FALSE));
        assertThat(dropped.id(), equalTo(id));
        assertTrue(dropped.synthetic());
    }

    /**
     * The columns of an index come from the properties of its fields. The parent of nested objects is a column, and its nested
     * fields are its children and not its properties, so they are no columns of the index.
     */
    public void testTheColumnsOfAnIndexDoNotIncludeNestedFields() {
        NestedEsField items = new NestedEsField(
            new EsField("items", DataType.NESTED, Map.of("count", value("count", DataType.LONG)), false, EsField.TimeSeriesFieldType.NONE),
            Map.of("qty", value("qty", DataType.LONG))
        );
        List<String> columns = new ArrayList<>();
        FieldAttribute.forEachMappedField(Source.EMPTY, null, Map.of("items", items), column -> columns.add(column.name()));
        assertThat(columns, contains("items", "items.count"));
    }

    /**
     * The mapped parent, a copy of it and a column of a merge of such columns are collection columns, as is the parent where a node
     * does not know the nested type yet. A dataset's list of structs is one by its field, although its column has the unsupported type.
     */
    public void testIsCollection() {
        FieldAttribute parent = new FieldAttribute(Source.EMPTY, "items", ITEMS);
        assertTrue(parent.isCollection());
        assertTrue(new Alias(Source.EMPTY, "i", parent).toAttribute().isCollection());
        assertTrue(Expressions.toReferenceAttributesPreservingIds(List.of(parent), List.of(), false).getFirst().isCollection());
        UnsupportedEsField older = new UnsupportedEsField("items", List.of("nested"));
        assertTrue(new UnsupportedAttribute(Source.EMPTY, "items", older).isCollection());
        UnsupportedEsField conflict = new UnsupportedEsField("items", List.of("nested", "keyword"));
        assertFalse(new UnsupportedAttribute(Source.EMPTY, "items", conflict).isCollection());

        assertFalse(new FieldAttribute(Source.EMPTY, "k", value("k", DataType.KEYWORD)).isCollection());
        assertFalse(new ReferenceAttribute(Source.EMPTY, null, "k", DataType.KEYWORD).isCollection());
        assertFalse(new UnresolvedAttribute(Source.EMPTY, "items").isCollection());
        DatasetField structs = DatasetField.list(
            "items",
            true,
            DatasetField.struct("e", true, Map.of("v", DatasetField.value("v", DataType.LONG, true)))
        );
        Attribute structsColumn = DatasetNestedAttribute.column(Source.EMPTY, structs);
        assertThat(structsColumn.dataType(), equalTo(DataType.UNSUPPORTED));
        assertTrue(structsColumn.isCollection());
        assertTrue(attribute(ITEMS).isCollection());
        DatasetField values = DatasetField.list("tags", true, DatasetField.value("e", DataType.KEYWORD, true));
        assertFalse(DatasetNestedAttribute.column(Source.EMPTY, values).isCollection());
    }
}
