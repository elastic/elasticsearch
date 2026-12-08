/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.type;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.ElementFields;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;

import java.util.List;

import static org.hamcrest.Matchers.instanceOf;

public class ElementFieldsTests extends ESTestCase {

    /** Dotted names become objects, as a struct's fields do in an index mapping. */
    public void testStructFieldsBecomeObjects() {
        EsField element = ElementFields.of("items", List.of(column("sku", DataType.KEYWORD), column("dims.w", DataType.DOUBLE)));

        assertEquals("items", element.getName());
        assertEquals(DataType.OBJECT, element.getDataType());
        EsField dims = element.getProperties().get("dims");
        assertEquals(DataType.OBJECT, dims.getDataType());
        assertEquals(DataType.DOUBLE, dims.getProperties().get("w").getDataType());
        assertEquals("dims.w:double, sku:keyword", ElementFields.describe(element));
    }

    public void testUnsupportedFieldIsAnUnsupportedLeaf() {
        EsField element = ElementFields.of("items", List.of(column("m", DataType.UNSUPPORTED)));

        EsField m = element.getProperties().get("m");
        assertThat(m, instanceOf(UnsupportedEsField.class));
        assertFalse(ElementFields.isCollection(m));
    }

    public void testInnerListOfStructsIsACollection() {
        EsField parts = ElementFields.of("parts", List.of(column("name", DataType.KEYWORD)));
        EsField element = ElementFields.of("items", List.of(listOfStructs("parts", parts)));

        EsField inner = element.getProperties().get("parts");
        assertTrue(ElementFields.isCollection(inner));
        assertEquals(DataType.KEYWORD, inner.getProperties().get("name").getDataType());
        assertEquals("parts:list of structs", ElementFields.describe(element));
    }

    public void testDuplicateNameIsRefused() {
        for (List<Attribute> columns : List.of(
            List.of(column("a", DataType.KEYWORD), column("a", DataType.LONG)),
            List.of(column("a", DataType.KEYWORD), column("a.b", DataType.LONG)),
            List.of(column("a.b", DataType.LONG), column("a", DataType.KEYWORD))
        )) {
            IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> ElementFields.of("items", columns));
            assertEquals("the element of [items] has more than one field [" + columns.get(1).name() + "]", e.getMessage());
        }
    }

    public void testTreeIsUnmodifiable() {
        EsField element = ElementFields.of("items", List.of(column("dims.w", DataType.DOUBLE)));

        expectThrows(UnsupportedOperationException.class, () -> element.getProperties().clear());
        expectThrows(UnsupportedOperationException.class, () -> element.getProperties().get("dims").getProperties().clear());
    }

    public void testUnionWidensSharedFieldsAndKeepsTheRest() {
        EsField a = ElementFields.of("items", List.of(column("qty", DataType.INTEGER), column("dims.w", DataType.DOUBLE)));
        EsField b = ElementFields.of("items", List.of(column("qty", DataType.LONG), column("dims.h", DataType.DOUBLE)));

        EsField union = ElementFields.union(a, b, ElementFieldsTests::widen);

        assertEquals("dims.h:double, dims.w:double, qty:long", ElementFields.describe(union));
        expectThrows(UnsupportedOperationException.class, () -> union.getProperties().get("dims").getProperties().clear());
    }

    /** A name that holds fields in one element and is a value in the other is unsupported, as for indices that disagree. */
    public void testUnionOfStructAndValueIsUnsupported() {
        EsField a = ElementFields.of("items", List.of(column("dims.w", DataType.DOUBLE)));
        EsField b = ElementFields.of("items", List.of(column("dims", DataType.KEYWORD)));

        for (EsField union : List.of(
            ElementFields.union(a, b, ElementFieldsTests::widen),
            ElementFields.union(b, a, ElementFieldsTests::widen)
        )) {
            EsField dims = union.getProperties().get("dims");
            assertThat(dims, instanceOf(UnsupportedEsField.class));
            assertTrue(dims.getProperties().isEmpty());
        }
    }

    public void testEstimatedBytesChargesEveryNode() {
        EsField element = ElementFields.of("items", List.of(column("sku", DataType.KEYWORD), column("dims.w", DataType.DOUBLE)));

        assertEquals(4, ElementFields.estimatedBytes(element, length -> 1));
    }

    private static DataType widen(DataType a, DataType b) {
        return a == DataType.INTEGER && b == DataType.LONG || a == DataType.LONG && b == DataType.INTEGER
            ? DataType.LONG
            : DataType.KEYWORD;
    }

    private static Attribute column(String name, DataType type) {
        return new ReferenceAttribute(Source.EMPTY, null, name, type, Nullability.TRUE, null, false);
    }

    private static Attribute listOfStructs(String name, EsField element) {
        return new ReferenceAttribute(Source.EMPTY, null, name, DataType.UNSUPPORTED, Nullability.TRUE, null, false, null, element);
    }
}
