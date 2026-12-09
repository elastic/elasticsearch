/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.type;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.ElementFields;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.datasources.spi.TypeWidening;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.instanceOf;

public class ElementFieldsTests extends ESTestCase {

    public void testDescribeNamesFieldsByDottedPath() {
        EsField element = element(value("sku", DataType.KEYWORD), struct("dims", value("w", DataType.DOUBLE)));

        assertEquals("items", element.getName());
        assertEquals(DataType.OBJECT, element.getDataType());
        assertEquals("dims.w:double, sku:keyword", ElementFields.describe(element));
    }

    /** A name with a dot in it is one field: the tree is built from structure, never by splitting names. */
    public void testDottedFieldNameIsOneField() {
        EsField element = element(value("a", DataType.KEYWORD), value("a.b", DataType.LONG), value(".", DataType.LONG));

        assertEquals(3, element.getProperties().size());
        assertEquals(DataType.LONG, element.getProperties().get("a.b").getDataType());
        assertEquals(3, ElementFields.fieldCount(element));
    }

    public void testUnsupportedValueIsNoCollection() {
        EsField m = value("m", DataType.UNSUPPORTED);

        assertThat(m, instanceOf(UnsupportedEsField.class));
        assertFalse(ElementFields.isCollection(m));
    }

    public void testInnerListOfStructsIsACollection() {
        EsField parts = ElementFields.collection("parts", element(value("name", DataType.KEYWORD)));
        EsField element = element(parts);

        assertTrue(ElementFields.isCollection(parts));
        assertEquals(DataType.KEYWORD, parts.getProperties().get("name").getDataType());
        assertEquals("parts:nested[name:keyword]", ElementFields.describe(element));
        assertEquals(2, ElementFields.fieldCount(element));
    }

    /** Every level, values and unsupported values included, is unmodifiable, so a cached tree can be shared between queries. */
    public void testTreeIsUnmodifiable() {
        EsField element = element(struct("dims", value("w", DataType.DOUBLE)), value("m", DataType.UNSUPPORTED));
        EsField union = ElementFields.union(element, element(value("m", DataType.UNSUPPORTED)), ElementFieldsTests::widen);

        for (EsField tree : List.of(element, union)) {
            expectThrows(UnsupportedOperationException.class, () -> tree.getProperties().clear());
            expectThrows(UnsupportedOperationException.class, () -> tree.getProperties().get("dims").getProperties().clear());
            EsField m = tree.getProperties().get("m");
            expectThrows(UnsupportedOperationException.class, () -> m.getProperties().put("x", value("x", DataType.LONG)));
        }
    }

    public void testUnionWidensSharedFieldsAndKeepsTheRest() {
        EsField a = element(value("qty", DataType.INTEGER), struct("dims", value("w", DataType.DOUBLE)));
        EsField b = element(value("qty", DataType.LONG), struct("dims", value("h", DataType.DOUBLE)));

        assertEquals(
            "dims.h:double, dims.w:double, qty:long",
            ElementFields.describe(ElementFields.union(a, b, ElementFieldsTests::widen))
        );
    }

    /** A struct and a value of one name are the value holding the struct's fields, whatever the order, as for index fields. */
    public void testUnionOfStructAndValueKeepsBoth() {
        EsField a = element(struct("dims", value("w", DataType.DOUBLE)));
        EsField b = element(value("dims", DataType.INTEGER));
        EsField c = element(value("dims", DataType.LONG));

        for (List<EsField> order : List.of(List.of(a, b, c), List.of(c, b, a), List.of(b, a, c))) {
            EsField union = ElementFields.union(
                ElementFields.union(order.get(0), order.get(1), ElementFieldsTests::widen),
                order.get(2),
                ElementFieldsTests::widen
            );
            EsField dims = union.getProperties().get("dims");
            assertEquals(order.toString(), DataType.LONG, dims.getDataType());
            assertEquals(order.toString(), DataType.DOUBLE, dims.getProperties().get("w").getDataType());
        }
    }

    /**
     * A list of structs and anything else of one name follow the column rule: the list loses its element and is an unsupported value,
     * which keeps a struct's fields as any value does. The result is the same whatever the order.
     */
    public void testUnionOfCollectionAndOtherShapesDropsTheElement() {
        EsField a = element(ElementFields.collection("x", element(value("y", DataType.KEYWORD))));
        EsField b = element(struct("x", value("w", DataType.DOUBLE)));
        EsField c = element(ElementFields.collection("x", element(value("z", DataType.LONG))));

        for (List<EsField> order : List.of(List.of(a, b, c), List.of(b, c, a), List.of(a, c, b), List.of(c, b, a))) {
            EsField union = ElementFields.union(
                ElementFields.union(order.get(0), order.get(1), ElementFieldsTests::widen),
                order.get(2),
                ElementFieldsTests::widen
            );
            EsField x = union.getProperties().get("x");
            assertFalse(order.toString(), ElementFields.isCollection(x));
            assertEquals(order.toString(), DataType.UNSUPPORTED, x.getDataType());
            assertEquals(order.toString(), "x:unsupported, x.w:double", ElementFields.describe(union));
        }
    }

    public void testDescribeDifferenceNamesOnlyWhatDiffers() {
        EsField a = element(value("sku", DataType.KEYWORD), value("qty", DataType.INTEGER));
        EsField b = element(value("sku", DataType.KEYWORD), value("qty", DataType.LONG), value("color", DataType.KEYWORD));

        assertEquals("qty:integer", ElementFields.describeDifference(a, b));
        assertEquals("color:keyword, qty:long", ElementFields.describeDifference(b, a));
        assertEquals(
            "",
            ElementFields.describeDifference(
                a,
                element(value("sku", DataType.KEYWORD), value("qty", DataType.INTEGER), value("n", DataType.LONG))
            )
        );
    }

    /** A difference inside a struct or an inner list of structs is named by its own path, not by the whole container. */
    public void testDescribeDifferenceDescendsIntoSharedContainers() {
        EsField[] wide = new EsField[25];
        EsField[] wideInteger = new EsField[25];
        for (int i = 0; i < wide.length; i++) {
            wide[i] = value("f" + (char) ('a' + i), DataType.LONG);
            wideInteger[i] = i == 24 ? value("fy", DataType.INTEGER) : wide[i];
        }
        EsField a = element(struct("s", wide), ElementFields.collection("parts", element(wide)));
        EsField b = element(struct("s", wideInteger), ElementFields.collection("parts", element(wideInteger)));

        assertEquals("parts:nested[fy:long], s.fy:long", ElementFields.describeDifference(a, b));
        assertEquals("parts:nested[fy:integer], s.fy:integer", ElementFields.describeDifference(b, a));
    }

    public void testDescribeIsBounded() {
        EsField[] fields = new EsField[25];
        for (int i = 0; i < fields.length; i++) {
            fields[i] = value("f" + (char) ('a' + i), DataType.LONG);
        }

        String described = ElementFields.describe(element(fields));

        assertTrue(described, described.startsWith("fa:long, fb:long"));
        assertTrue(described, described.endsWith("ft:long, and 5 more"));
    }

    public void testEstimatedBytesChargesEveryNode() {
        EsField element = element(value("sku", DataType.KEYWORD), struct("dims", value("w", DataType.DOUBLE)));

        assertEquals(4, ElementFields.estimatedBytes(element, length -> 1));
    }

    /** The rule {@code union_by_name} widens two columns' types by. */
    private static DataType widen(DataType a, DataType b) {
        return TypeWidening.join(a, b);
    }

    private static EsField value(String name, DataType type) {
        return ElementFields.value(name, type);
    }

    private static EsField struct(String name, EsField... fields) {
        return ElementFields.struct(name, byName(fields));
    }

    private static EsField element(EsField... fields) {
        return ElementFields.element("items", byName(fields));
    }

    private static Map<String, EsField> byName(EsField... fields) {
        Map<String, EsField> byName = new HashMap<>();
        for (EsField field : fields) {
            byName.put(field.getName(), field);
        }
        return byName;
    }
}
