/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.common.collection;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.common.collection.CollectionSchema.Child;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.ArrayList;
import java.util.List;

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

}
