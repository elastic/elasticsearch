/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.common.collection;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.common.collection.CollectionSchema.Child;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.DatasetNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.IndexNestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.NestedAttribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.ChildTypes;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.core.type.UnsupportedEsField;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.expression.function.scalar.map.MapLike;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;

public class CollectionSchemaTests extends ESTestCase {
    private static final CollectionSchema PARTS = CollectionSchema.of(Child.of("sku", DataType.KEYWORD));
    private static final CollectionSchema ITEMS = CollectionSchema.of(
        Child.of("qty", DataType.LONG),
        Child.of("dims.w", DataType.DOUBLE),
        Child.nested("parts", PARTS)
    );

    public void testChildTypeIsTheTypeOfTheChildOfThatName() {
        assertThat(ITEMS.childType("qty"), is(DataType.LONG));
        assertThat(ITEMS.childType("dims.w"), is(DataType.DOUBLE));
        assertThat(ITEMS.childType("parts"), is(DataType.NESTED));
    }

    public void testChildTypeOfAMissingChildIsNull() {
        assertThat(ITEMS.childType("price"), nullValue());
        assertThat(ITEMS.childType("dims"), nullValue());
        assertThat(ITEMS.childType("parts.sku"), nullValue());
    }

    public void testAChildKeepsItsOrder() {
        assertThat(ITEMS.children().stream().map(Child::name).toList(), contains("qty", "dims.w", "parts"));
        assertThat(ITEMS.children().stream().map(Child::type).toList(), contains(DataType.LONG, DataType.DOUBLE, DataType.NESTED));
    }

    public void testANestedChildHasTheSchemaOfItsElements() {
        assertThat(ITEMS.children().get(2).schema(), is(PARTS));
        assertThat(ITEMS.children().get(0).schema(), nullValue());
    }

    public void testASchemaNamesEachChildOnce() {
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> CollectionSchema.of(Child.of("qty", DataType.LONG), Child.of("qty", DataType.KEYWORD))
        );
        assertThat(e.getMessage(), equalTo("a collection schema has more than one child [qty]"));
    }

    public void testANestedChildNeedsASchema() {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new Child("parts", DataType.NESTED, null));
        assertThat(e.getMessage(), equalTo("the nested child [parts] needs the schema of its elements"));
    }

    public void testAChildNeedsANameAndAType() {
        expectThrows(NullPointerException.class, () -> Child.of(null, DataType.LONG));
        expectThrows(NullPointerException.class, () -> Child.of("qty", null));
    }

    public void testOnlyANestedChildHasASchema() {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new Child("qty", DataType.LONG, PARTS));
        assertThat(e.getMessage(), equalTo("the child [qty] of type [long] has no elements to describe"));
    }

    public void testASchemaKeepsItsOwnChildren() {
        List<Child> children = new ArrayList<>(List.of(Child.of("qty", DataType.LONG)));
        CollectionSchema schema = new CollectionSchema(children);
        children.clear();
        assertThat(schema.children(), contains(Child.of("qty", DataType.LONG)));
    }

    public void testTreeIsTheNameTypeAndChildrenOfEachChild() {
        assertThat(
            ITEMS.tree(),
            equalTo(
                List.of(
                    Map.of("name", "qty", "type", "long"),
                    Map.of("name", "dims.w", "type", "double"),
                    Map.of("name", "parts", "type", "nested", "children", List.of(Map.of("name", "sku", "type", "keyword")))
                )
            )
        );
    }

    public void testColumnMetadataIsTheTreeOfTheValueOfEachColumnThatHoldsOne() {
        IndexNestedAttribute items = attribute(nested(Map.of("qty", value("qty", DataType.LONG), "sku", value("sku", DataType.KEYWORD))));
        Attribute plain = new ReferenceAttribute(Source.EMPTY, null, "plain", DataType.NESTED, Nullability.TRUE, null, false);
        Attribute id = new ReferenceAttribute(Source.EMPTY, null, "id", DataType.KEYWORD, Nullability.TRUE, null, false);
        assertThat(
            CollectionSchema.columnMetadata(List.of(id, items, plain)),
            equalTo(
                Map.of(
                    items.id(),
                    Map.of("children", List.of(Map.of("name", "qty", "type", "long"), Map.of("name", "sku", "type", "keyword")))
                )
            )
        );
    }

    public void testAColumnThatHoldsNoValueHasNoValueSchema() {
        assertThat(
            CollectionSchema.ofValue(new ReferenceAttribute(Source.EMPTY, null, "plain", DataType.NESTED, Nullability.TRUE, null, false)),
            nullValue()
        );
    }

    public void testFromAnIndexNestedFieldIsTheTreeOfItsChildrenInPathOrder() {
        assertThat(
            CollectionSchema.from(indexColumn()),
            equalTo(
                CollectionSchema.of(
                    Child.of("dims.w", DataType.DOUBLE),
                    Child.nested("parts", CollectionSchema.of(Child.of("id", DataType.KEYWORD))),
                    Child.of("qty", DataType.LONG),
                    Child.of("sku", DataType.KEYWORD)
                )
            )
        );
    }

    public void testFromAnIndexNestedFieldHasAnUnsupportedChildUnsupported() {
        assertThat(
            CollectionSchema.from(indexColumnWithAnUnsupportedChild()),
            equalTo(CollectionSchema.of(Child.of("n", DataType.LONG), Child.of("shape", DataType.UNSUPPORTED)))
        );
    }

    public void testFromADatasetListOfStructsIsTheSameTreeAsAnIndexGives() {
        assertThat(
            CollectionSchema.from(datasetColumn()),
            equalTo(
                CollectionSchema.of(
                    Child.nested("parts", CollectionSchema.of(Child.of("pn", DataType.KEYWORD))),
                    Child.of("qty", DataType.LONG)
                )
            )
        );
    }

    public void testFromAColumnWithAPathOfTwoFieldsHasItUnsupported() {
        assertThat(
            CollectionSchema.from(datasetColumnWithAPathOfTwoFields()),
            equalTo(CollectionSchema.of(Child.of("a.b", DataType.UNSUPPORTED)))
        );
    }

    public void testFromARenamedColumnIsTheSchemaOfItsField() {
        NestedEsField items = nested(Map.of("qty", value("qty", DataType.LONG)));
        IndexNestedAttribute column = attribute(items);
        NestedAttribute<?> renamed = NestedAttribute.of(new Alias(Source.EMPTY, "i", column).toAttribute());
        assertThat(CollectionSchema.from(renamed), equalTo(CollectionSchema.from(column)));
    }

    public void testFromHasTheChildTypesOfTheColumn() {
        for (NestedAttribute<?> column : List.of(
            indexColumn(),
            indexColumnWithAnUnsupportedChild(),
            datasetColumn(),
            datasetColumnWithAPathOfTwoFields()
        )) {
            assertHasTheChildTypesOf(column, CollectionSchema.from(column));
        }
    }

    private static void assertHasTheChildTypesOf(NestedAttribute<?> column, CollectionSchema schema) {
        ChildTypes childTypes = MapLike.childTypesOf((Attribute) column);
        assertThat(schema.children().stream().map(Child::name).toList(), equalTo(List.copyOf(column.childFields().keySet())));
        for (Child child : schema.children()) {
            assertThat(child.name(), child.type(), equalTo(childTypes.childType(child.name())));
            if (child.type() == DataType.NESTED) {
                assertHasTheChildTypesOf(NestedAttribute.of(column.children(Source.EMPTY).get(child.name())), child.schema());
            }
        }
    }

    private static IndexNestedAttribute indexColumn() {
        NestedEsField parts = new NestedEsField(
            new EsField("parts", DataType.NESTED, Map.of(), false, EsField.TimeSeriesFieldType.NONE),
            Map.of("id", value("id", DataType.KEYWORD)),
            Set.of()
        );
        NestedEsField items = nested(
            Map.of(
                "sku",
                value("sku", DataType.KEYWORD),
                "qty",
                value("qty", DataType.LONG),
                "dims",
                new EsField("dims", DataType.OBJECT, Map.of("w", value("w", DataType.DOUBLE)), false, EsField.TimeSeriesFieldType.NONE),
                "parts",
                parts
            )
        );
        return attribute(items);
    }

    private static IndexNestedAttribute indexColumnWithAnUnsupportedChild() {
        return attribute(nested(Map.of("n", value("n", DataType.LONG), "shape", new UnsupportedEsField("shape", List.of("some_type")))));
    }

    private static NestedAttribute<?> datasetColumn() {
        DatasetField pn = DatasetField.value("pn", DataType.KEYWORD, true);
        DatasetField parts = DatasetField.list("parts", true, DatasetField.struct("e", true, Map.of("pn", pn)));
        DatasetField qty = DatasetField.value("qty", DataType.LONG, false);
        DatasetField items = DatasetField.list("items", true, DatasetField.struct("e", true, Map.of("qty", qty, "parts", parts)));
        return NestedAttribute.of(DatasetNestedAttribute.column(Source.EMPTY, items, true));
    }

    private static NestedAttribute<?> datasetColumnWithAPathOfTwoFields() {
        DatasetField ab = DatasetField.struct("a", true, Map.of("b", DatasetField.value("b", DataType.LONG, true)));
        DatasetField dotted = DatasetField.value("a.b", DataType.KEYWORD, true);
        DatasetField items = DatasetField.list("items", true, DatasetField.struct("e", true, Map.of("a", ab, "a.b", dotted)));
        return NestedAttribute.of(DatasetNestedAttribute.column(Source.EMPTY, items, true));
    }

    private static NestedEsField nested(Map<String, EsField> nestedFields) {
        return new NestedEsField(
            new EsField("items", DataType.NESTED, Map.of(), false, EsField.TimeSeriesFieldType.NONE),
            nestedFields,
            Set.of()
        );
    }

    private static EsField value(String name, DataType type) {
        return new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
    }

    private static IndexNestedAttribute attribute(NestedEsField field) {
        return new IndexNestedAttribute(Source.EMPTY, null, field.name(), field, field.name(), Nullability.TRUE, null, false);
    }
}
