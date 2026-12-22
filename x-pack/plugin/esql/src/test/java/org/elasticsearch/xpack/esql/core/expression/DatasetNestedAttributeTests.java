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
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.MapLike;

import java.util.List;
import java.util.Map;
import java.util.SortedMap;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;

public class DatasetNestedAttributeTests extends ESTestCase {
    private static final DatasetField ANSWERS = DatasetField.list("answers", true, DatasetField.value("e", DataType.KEYWORD, true));

    private static DatasetNestedAttribute attribute(DatasetField field) {
        return new DatasetNestedAttribute(Source.EMPTY, null, field.name(), field, field.name(), Nullability.TRUE, null, false);
    }

    private static ReferenceAttribute reference(DatasetNestedAttribute attr) {
        return new ReferenceAttribute(Source.EMPTY, null, attr.name(), attr.dataType(), attr.nullable(), attr.id(), attr.synthetic());
    }

    public void testToString() {
        DatasetNestedAttribute attr = attribute(ANSWERS);
        assertThat(attr.toString(), equalTo("answers{r}#" + attr.id()));
        assertThat(attr.toString(), equalTo(reference(attr).toString()));
    }

    public void testField() {
        DatasetNestedAttribute attr = attribute(ANSWERS);
        assertSame(ANSWERS, attr.field());
        assertThat(attr.dataType(), equalTo(DataType.UNSUPPORTED));
    }

    public void testEqualsSameId() {
        DatasetNestedAttribute a = attribute(ANSWERS);
        DatasetNestedAttribute b = (DatasetNestedAttribute) a.withId(a.id());
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
    }

    public void testNotEqualWithDifferentField() {
        DatasetNestedAttribute a = attribute(ANSWERS);
        DatasetField other = DatasetField.list("answers", true, DatasetField.value("e", DataType.LONG, true));
        DatasetNestedAttribute b = new DatasetNestedAttribute(
            Source.EMPTY,
            null,
            "answers",
            other,
            "answers",
            Nullability.TRUE,
            a.id(),
            false
        );
        assertNotEquals(a, b);
        assertNotEquals(a.ignoreId(), b.ignoreId());
    }

    public void testNotEqualToReferenceAttribute() {
        DatasetNestedAttribute attr = attribute(ANSWERS);
        assertNotEquals(attr, reference(attr));
        assertNotEquals(reference(attr), attr);
        assertTrue(attr.semanticEquals(reference(attr)));
    }

    /**
     * Every {@code withName}/{@code withId}/... helper routes through {@code clone}, whose signature does not include the
     * field. A renamed attribute's field keeps its own name.
     */
    public void testCloneHelpersKeepField() {
        DatasetNestedAttribute attr = attribute(ANSWERS);
        assertSame(ANSWERS, ((DatasetNestedAttribute) attr.withName("renamed")).field());
        assertSame(ANSWERS, ((DatasetNestedAttribute) attr.withId(new NameId())).field());
        assertSame(ANSWERS, ((DatasetNestedAttribute) attr.withQualifier("q")).field());
        assertSame(ANSWERS, ((DatasetNestedAttribute) attr.withNullability(Nullability.FALSE)).field());
        assertSame(ANSWERS, ((DatasetNestedAttribute) attr.withLocation(new Source(1, 1, "answers"))).field());
        assertSame(ANSWERS, ((DatasetNestedAttribute) attr.canonical()).field());
    }

    public void testWithDataTypeIsRefused() {
        DatasetNestedAttribute attr = attribute(ANSWERS);
        Exception e = expectThrows(UnsupportedOperationException.class, () -> attr.withDataType(DataType.KEYWORD));
        assertThat(e.getMessage(), equalTo("DatasetNestedAttribute obtains its type from the contained DatasetField."));
    }

    public void testFieldIsAListOrAMap() {
        DatasetField key = DatasetField.value("k", DataType.KEYWORD, false);
        DatasetField value = DatasetField.value("v", DataType.LONG, true);
        assertThat(attribute(DatasetField.map("tags", true, key, value)).name(), equalTo("tags"));
        expectThrows(AssertionError.class, () -> attribute(value));
        expectThrows(AssertionError.class, () -> attribute(DatasetField.struct("s", true, Map.of("v", value))));
    }

    public void testAliasKeepsField() {
        DatasetNestedAttribute attr = attribute(ANSWERS);
        Attribute renamed = new Alias(Source.EMPTY, "a", attr).toAttribute();
        assertThat(renamed.name(), equalTo("a"));
        assertThat(renamed.dataType(), equalTo(DataType.UNSUPPORTED));
        assertThat(renamed.nullable(), equalTo(Nullability.TRUE));
        assertSame(ANSWERS, ((DatasetNestedAttribute) renamed).field());
    }

    /**
     * The children of a list of structs are columns named after the column, whatever it was renamed to. A list below an
     * element is the same attribute, knows where it is in the source, and gives its own children the same way.
     */
    public void testChildrenAreColumnsNamedAfterTheColumn() {
        DatasetField pn = DatasetField.value("pn", DataType.KEYWORD, true);
        DatasetField parts = DatasetField.list("parts", true, DatasetField.struct("e", true, Map.of("pn", pn)));
        DatasetField qty = DatasetField.value("qty", DataType.LONG, false);
        DatasetField items = DatasetField.list("items", true, DatasetField.struct("e", true, Map.of("qty", qty, "parts", parts)));
        DatasetNestedAttribute renamed = (DatasetNestedAttribute) new Alias(Source.EMPTY, "i", attribute(items)).toAttribute();
        assertThat(renamed.fieldPath(), equalTo("items"));

        SortedMap<String, Attribute> children = renamed.children(Source.EMPTY);
        assertThat(children.keySet(), contains("parts", "qty"));
        Attribute value = children.get("qty");
        assertThat(value.getClass(), equalTo(ReferenceAttribute.class));
        assertThat(value.name(), equalTo("i.qty"));
        assertThat(value.dataType(), equalTo(DataType.LONG));
        assertThat(value.nullable(), equalTo(Nullability.TRUE));

        DatasetNestedAttribute inner = (DatasetNestedAttribute) children.get("parts");
        assertThat(inner.name(), equalTo("i.parts"));
        assertThat(inner.fieldPath(), equalTo("items.parts"));
        // a copy of the list below keeps where it is in the source
        DatasetNestedAttribute copy = (DatasetNestedAttribute) new Alias(Source.EMPTY, "p", inner).toAttribute();
        assertThat(copy.fieldPath(), equalTo("items.parts"));
        assertNotEquals(
            inner,
            new DatasetNestedAttribute(Source.EMPTY, null, "i.parts", inner.field(), "parts", Nullability.TRUE, inner.id(), false)
        );
        Attribute below = inner.children(Source.EMPTY).get("pn");
        assertThat(below.name(), equalTo("i.parts.pn"));
        assertThat(below.dataType(), equalTo(DataType.KEYWORD));
    }

    public void testAListOfValuesAndAMapHaveNoChildren() {
        DatasetField key = DatasetField.value("k", DataType.KEYWORD, false);
        DatasetField value = DatasetField.value("v", DataType.LONG, true);
        assertTrue(attribute(ANSWERS).children(Source.EMPTY).isEmpty());
        assertTrue(attribute(DatasetField.map("tags", true, key, value)).children(Source.EMPTY).isEmpty());
    }

    /**
     * A dataset's field answers the type of a child as an index's does, by path, and it is the type of the attribute that
     * stands for the child. A path that two fields have is one child that cannot be used, and says why.
     */
    public void testChildType() {
        DatasetField w = DatasetField.value("w", DataType.DOUBLE, true);
        DatasetField dims = DatasetField.struct("dims", true, Map.of("w", w));
        DatasetField parts = DatasetField.list("parts", true, DatasetField.struct("e", true, Map.of("pn", w.withName("pn"))));
        DatasetField ab = DatasetField.struct("a", true, Map.of("b", DatasetField.value("b", DataType.LONG, true)));
        DatasetField dotted = DatasetField.value("a.b", DataType.KEYWORD, true);
        DatasetField items = DatasetField.list(
            "items",
            true,
            DatasetField.struct("e", true, Map.of("dims", dims, "parts", parts, "a", ab, "a.b", dotted))
        );
        DatasetNestedAttribute renamed = (DatasetNestedAttribute) new Alias(Source.EMPTY, "i", attribute(items)).toAttribute();
        ChildTypes schema = MapLike.childTypesOf(renamed);
        assertThat(schema.childType("dims.w"), equalTo(DataType.DOUBLE));
        assertThat(schema.childType("parts"), equalTo(DataType.UNSUPPORTED));
        assertNull(schema.childType("dims"));
        assertNull(schema.childType("nope"));
        assertSame(w, renamed.childField("dims.w"));
        assertNull(renamed.childField("nope"));

        // a struct `a` with a field `b`, next to a field named `a.b`
        assertThat(schema.childType("a.b"), equalTo(DataType.UNSUPPORTED));
        assertNull(renamed.childField("a.b"));
        SortedMap<String, Attribute> children = renamed.children(Source.EMPTY);
        assertThat(children.keySet(), contains("a.b", "dims.w", "parts"));
        UnsupportedAttribute ambiguous = (UnsupportedAttribute) children.get("a.b");
        assertThat(ambiguous.name(), equalTo("i.a.b"));
        assertThat(ambiguous.field().getOriginalTypes(), contains("keyword", "long"));
        assertThat(ambiguous.unresolvedMessage(), equalTo("Cannot use field [i.a.b]: [i] has more than one field of that name"));
        children.forEach((path, child) -> assertThat(path, schema.childType(path), equalTo(child.dataType())));
        // the field answers the same, and the attribute collects its child fields once
        children.keySet().forEach(path -> assertThat(path, items.childType(path), equalTo(schema.childType(path))));
        assertSame(renamed.childFields(), renamed.childFields());
        expectThrows(UnsupportedOperationException.class, () -> renamed.childFields().clear());
    }

    public void testAListOfStructsIsANestedColumnWhereEveryNodeKnowsTheType() {
        DatasetField items = listOfStructs("items");
        assertThat(DatasetNestedAttribute.column(Source.EMPTY, items, true).dataType(), equalTo(DataType.NESTED));
        assertThat(DatasetNestedAttribute.column(Source.EMPTY, items, false).dataType(), equalTo(DataType.UNSUPPORTED));
        assertThat(DatasetNestedAttribute.column(Source.EMPTY, items).dataType(), equalTo(DataType.UNSUPPORTED));
        assertThat(items.dataType(), equalTo(DataType.UNSUPPORTED));
    }

    public void testOnlyAListOfStructsIsANestedColumn() {
        DatasetField key = DatasetField.value("k", DataType.KEYWORD, false);
        DatasetField value = DatasetField.value("v", DataType.LONG, true);
        for (DatasetField field : List.of(
            ANSWERS,
            DatasetField.map("tags", true, key, value),
            DatasetField.list("ll", true, ANSWERS.withName("e")),
            DatasetField.list("lm", true, DatasetField.map("e", true, key, value))
        )) {
            assertThat(field.name(), DatasetNestedAttribute.column(Source.EMPTY, field, true).dataType(), equalTo(DataType.UNSUPPORTED));
        }
        assertThat(DatasetNestedAttribute.column(Source.EMPTY, value, true).dataType(), equalTo(DataType.LONG));
    }

    /**
     * A list of structs below an element is a nested column where its parent is, as an index's nested object below another is, and
     * keeps the type of its field where a node does not know the nested type.
     */
    public void testAListOfStructsBelowTheElementIsNestedWhereItsParentIs() {
        DatasetField parts = listOfStructs("parts");
        DatasetField items = DatasetField.list("items", true, DatasetField.struct("e", true, Map.of("parts", parts)));
        for (boolean nestedType : new boolean[] { true, false }) {
            DatasetNestedAttribute column = (DatasetNestedAttribute) DatasetNestedAttribute.column(Source.EMPTY, items, nestedType);
            Attribute child = column.children(Source.EMPTY).get("parts");
            assertThat(child.dataType(), equalTo(nestedType ? DataType.NESTED : DataType.UNSUPPORTED));
            assertThat(child.dataType(), equalTo(MapLike.childTypesOf(column).childType("parts")));
        }
    }

    public void testCopiesKeepTheNestedType() {
        DatasetField items = listOfStructs("items");
        DatasetNestedAttribute column = (DatasetNestedAttribute) DatasetNestedAttribute.column(Source.EMPTY, items, true);
        DatasetNestedAttribute alias = (DatasetNestedAttribute) new Alias(Source.EMPTY, "a", column).toAttribute();
        assertThat(alias.dataType(), equalTo(DataType.NESTED));
        assertSame(items, alias.field());
        assertThat(column.withName("renamed").dataType(), equalTo(DataType.NESTED));
        assertThat(column.withId(new NameId()).dataType(), equalTo(DataType.NESTED));
        assertThat(column.asReference(Source.EMPTY, "r", Nullability.TRUE, null, false).dataType(), equalTo(DataType.NESTED));
        assertNotEquals(column, DatasetNestedAttribute.column(Source.EMPTY, items, false).withId(column.id()));
    }

    public void testOnlyAListOfStructsTakesTheNestedType() {
        DatasetNestedAttribute values = new DatasetNestedAttribute(
            Source.EMPTY,
            null,
            "a",
            ANSWERS,
            "a",
            true,
            Nullability.TRUE,
            null,
            false
        );
        assertThat(values.dataType(), equalTo(DataType.UNSUPPORTED));
        DatasetField items = listOfStructs("items");
        DatasetNestedAttribute structs = new DatasetNestedAttribute(
            Source.EMPTY,
            null,
            "i",
            items,
            "i",
            true,
            Nullability.TRUE,
            null,
            false
        );
        assertThat(structs.dataType(), equalTo(DataType.NESTED));
    }

    private static DatasetField listOfStructs(String name) {
        DatasetField value = DatasetField.value("v", DataType.LONG, true);
        return DatasetField.list(name, true, DatasetField.struct("e", true, Map.of("v", value)));
    }

    /** Only a list whose element is a struct can be expanded, and only it has children. */
    public void testIsExpandable() {
        DatasetField key = DatasetField.value("k", DataType.KEYWORD, false);
        DatasetField value = DatasetField.value("v", DataType.LONG, true);
        DatasetField map = DatasetField.map("tags", true, key, value);
        DatasetField lists = DatasetField.list("ll", true, ANSWERS.withName("e"));
        DatasetField structs = DatasetField.list("items", true, DatasetField.struct("e", true, Map.of("v", value)));
        assertTrue(attribute(structs).isExpandable());
        for (DatasetField field : List.of(ANSWERS, map, lists)) {
            assertFalse(field.name(), attribute(field).isExpandable());
            assertTrue(field.name(), attribute(field).childFields().isEmpty());
            assertNull(field.name(), field.childType("e"));
            assertNull(field.name(), field.childType("v"));
        }
    }
}
