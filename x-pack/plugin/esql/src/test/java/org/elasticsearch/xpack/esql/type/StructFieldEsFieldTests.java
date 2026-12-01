/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.type;

import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.StructFieldEsField;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.is;

/** PROTOTYPE (map type). The struct field travels to the data node with the map and the struct field it reads. */
public class StructFieldEsFieldTests extends AbstractEsFieldTypeTests<StructFieldEsField> {
    @Override
    protected StructFieldEsField createTestInstance() {
        return new StructFieldEsField(
            randomAlphaOfLength(5),
            randomFrom(DataType.KEYWORD, DataType.LONG, DataType.DOUBLE, DataType.TEXT),
            new EsField.InStructs(randomAlphaOfLength(4), randomFrom("_key", "_value", randomAlphaOfLength(3)), randomBoolean())
        );
    }

    @Override
    protected StructFieldEsField mutateInstance(StructFieldEsField instance) {
        String name = instance.getName();
        DataType type = instance.getDataType();
        String path = instance.path();
        String field = instance.field();
        boolean keyed = instance.inStructs().keyed();
        switch (between(0, 4)) {
            case 0 -> name = randomAlphaOfLength(name.length() + 1);
            case 1 -> type = randomValueOtherThan(type, () -> randomFrom(DataType.KEYWORD, DataType.LONG, DataType.DOUBLE));
            case 2 -> path = randomAlphaOfLength(path.length() + 1);
            case 3 -> field = randomAlphaOfLength(field.length() + 1);
            case 4 -> keyed = keyed == false;
            default -> throw new IllegalArgumentException();
        }
        return new StructFieldEsField(name, type, new EsField.InStructs(path, field, keyed));
    }

    /** Its values are not at its name: the property every pushdown and statistics rule asks. */
    public void testValuesAreInTheStructs() {
        StructFieldEsField field = new StructFieldEsField("sku", DataType.KEYWORD, "items", "sku");
        assertThat(field.valuesAtName(), is(false));
        assertThat(field.inStructs(), equalTo(new EsField.InStructs("items", "sku", false)));
        assertThat(field.withDataType(DataType.LONG).inStructs(), equalTo(field.inStructs()));
    }

    /** A keyed read of an open map projects the map, and its values are at its name: the map's keyed field. */
    public void testKeyedValuesAreAtTheirName() {
        StructFieldEsField field = new StructFieldEsField("color", DataType.KEYWORD, new EsField.InStructs("attrs", "color", true));
        assertThat(field.valuesAtName(), is(true));
        assertThat(field.inStructs().name(), equalTo("attrs.color"));
        assertThat(field.isAggregatable(), is(true));
    }
}
