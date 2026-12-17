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
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;

public class NestedCollectionAttributeTests extends ESTestCase {
    private static final EsField ITEMS = items(
        Map.of("sku", new EsField("sku", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE))
    );

    private static EsField items(Map<String, EsField> children) {
        return new NestedEsField(new EsField("items", DataType.NESTED, Map.of(), false, EsField.TimeSeriesFieldType.NONE), children);
    }

    private static NestedCollectionAttribute attribute(String path, EsField field) {
        return new NestedCollectionAttribute(Source.EMPTY, null, "o", path, field, Nullability.TRUE, null, false);
    }

    private static ReferenceAttribute reference(NestedCollectionAttribute attr) {
        return new ReferenceAttribute(Source.EMPTY, null, attr.name(), attr.dataType(), attr.nullable(), attr.id(), attr.synthetic());
    }

    private static FieldAttribute mappedParent() {
        return new FieldAttribute(Source.EMPTY, null, null, "items", ITEMS, false);
    }

    public void testToString() {
        NestedCollectionAttribute attr = attribute("items", ITEMS);
        assertThat(attr.toString(), equalTo("o{r}#" + attr.id()));
        assertThat(attr.toString(), equalTo(reference(attr).toString()));
    }

    public void testPathAndField() {
        NestedCollectionAttribute attr = attribute("items", ITEMS);
        assertThat(attr.path(), equalTo("items"));
        assertThat(attr.field(), sameInstance(ITEMS));
        assertThat(attr.dataType(), equalTo(DataType.NESTED));
    }

    public void testEqualsSameId() {
        NestedCollectionAttribute a = attribute("items", ITEMS);
        NestedCollectionAttribute b = (NestedCollectionAttribute) a.withId(a.id());
        assertThat(b, equalTo(a));
        assertThat(b.hashCode(), equalTo(a.hashCode()));
    }

    public void testNotEqualWithDifferentPathOrField() {
        NestedCollectionAttribute a = attribute("items", ITEMS);
        NestedCollectionAttribute otherPath = new NestedCollectionAttribute(
            Source.EMPTY,
            null,
            "o",
            "events",
            ITEMS,
            Nullability.TRUE,
            a.id(),
            false
        );
        EsField otherChildren = items(Map.of());
        NestedCollectionAttribute otherField = new NestedCollectionAttribute(
            Source.EMPTY,
            null,
            "o",
            "items",
            otherChildren,
            Nullability.TRUE,
            a.id(),
            false
        );
        assertThat(otherPath, not(equalTo(a)));
        assertThat(otherField, not(equalTo(a)));
        assertThat(otherField.ignoreId(), not(equalTo(a.ignoreId())));
    }

    public void testNotEqualToReferenceAttribute() {
        NestedCollectionAttribute attr = attribute("items", ITEMS);
        assertThat(reference(attr), not(equalTo(attr)));
        assertThat(attr, not(equalTo(reference(attr))));
        assertTrue(attr.semanticEquals(reference(attr)));
    }

    public void testCloneHelpersKeepTheCollection() {
        NestedCollectionAttribute attr = attribute("items", ITEMS);
        for (Expression copy : List.<Expression>of(
            attr.withName("renamed"),
            attr.withId(new NameId()),
            attr.withQualifier("q"),
            attr.withNullability(Nullability.FALSE),
            attr.withLocation(new Source(1, 1, "o")),
            attr.canonical()
        )) {
            assertThat(((NestedCollectionAttribute) copy).path(), equalTo("items"));
            assertThat(((NestedCollectionAttribute) copy).field(), sameInstance(ITEMS));
        }
    }

    public void testWithDataTypeIsRefused() {
        NestedCollectionAttribute attr = attribute("items", ITEMS);
        Exception e = expectThrows(UnsupportedOperationException.class, () -> attr.withDataType(DataType.KEYWORD));
        assertThat(e.getMessage(), equalTo("NestedCollectionAttribute obtains its type from the field of its collection."));
    }

    public void testACopyOfTheMappedParentCarriesItsCollection() {
        Attribute copy = new Alias(Source.EMPTY, "o", mappedParent()).toAttribute();
        assertThat(copy, instanceOf(NestedCollectionAttribute.class));
        assertThat(copy.name(), equalTo("o"));
        assertThat(((NestedCollectionAttribute) copy).path(), equalTo("items"));
        assertThat(((NestedCollectionAttribute) copy).field(), sameInstance(ITEMS));
    }

    public void testACopyOfACopyCarriesTheSameCollection() {
        Attribute first = new Alias(Source.EMPTY, "o", mappedParent()).toAttribute();
        Attribute second = new Alias(Source.EMPTY, "p", first).toAttribute();
        assertThat(second.name(), equalTo("p"));
        assertThat(((NestedCollectionAttribute) second).path(), equalTo("items"));
        assertThat(((NestedCollectionAttribute) second).field(), sameInstance(ITEMS));
    }

    public void testACopyOfAnotherColumnCarriesNoCollection() {
        EsField keyword = new EsField("id", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
        Attribute copy = new Alias(Source.EMPTY, "o", new FieldAttribute(Source.EMPTY, null, null, "id", keyword, false)).toAttribute();
        assertThat(copy, not(instanceOf(NestedCollectionAttribute.class)));
        UnsupportedEsField geoShape = new UnsupportedEsField("shape", List.of("geo_shape"));
        Attribute unsupported = new Alias(Source.EMPTY, "s", new UnsupportedAttribute(Source.EMPTY, "shape", geoShape)).toAttribute();
        assertThat(unsupported, not(instanceOf(NestedCollectionAttribute.class)));
    }
}
