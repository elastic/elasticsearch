/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.type;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.SerializationTestUtils;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.NestedEsField;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamInput;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamOutput;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;

public class NestedEsFieldTests extends ESTestCase {
    private static final EsField SKU = new EsField("sku", DataType.KEYWORD, Map.of(), true, EsField.TimeSeriesFieldType.NONE);
    private static final EsField CALC = new EsField("calc", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE);

    private static EsField items(Map<String, EsField> properties) {
        return new EsField("items", DataType.NESTED, properties, false, EsField.TimeSeriesFieldType.NONE);
    }

    public void testTheChildrenAreApartFromTheProperties() {
        NestedEsField field = new NestedEsField(items(Map.of("calc", CALC)), Map.of("sku", SKU));
        assertThat(field.children(), equalTo(Map.of("sku", SKU)));
        assertThat(field.getProperties(), equalTo(Map.of("calc", CALC)));
        assertThat(field.getDataType(), equalTo(DataType.NESTED));
    }

    public void testNewPropertiesKeepTheChildren() {
        EsField field = new NestedEsField(items(Map.of()), Map.of("sku", SKU)).withProperties(Map.of("calc", CALC));
        assertThat(((NestedEsField) field).children(), equalTo(Map.of("sku", SKU)));
        assertThat(field.getProperties(), equalTo(Map.of("calc", CALC)));
    }

    public void testFieldsWithOtherChildrenDiffer() {
        NestedEsField field = new NestedEsField(items(Map.of()), Map.of("sku", SKU));
        assertThat(new NestedEsField(items(Map.of()), Map.of("sku", SKU)), equalTo(field));
        assertThat(new NestedEsField(items(Map.of()), Map.of()), not(equalTo(field)));
        assertThat(items(Map.of()), not(equalTo(field)));
    }

    public void testItIsWrittenAsTheFieldItExtends() throws IOException {
        EsField read = roundTrip(new NestedEsField(items(Map.of("calc", CALC)), Map.of("sku", SKU)));
        assertThat(read, not(instanceOf(NestedEsField.class)));
        assertThat(read, equalTo(items(Map.of("calc", CALC))));
    }

    private static EsField roundTrip(EsField field) throws IOException {
        try (BytesStreamOutput output = new BytesStreamOutput(); var pso = new PlanStreamOutput(output, EsqlTestUtils.TEST_CFG)) {
            pso.setTransportVersion(TransportVersion.current());
            field.writeTo(pso);
            try (
                StreamInput in = new NamedWriteableAwareStreamInput(output.bytes().streamInput(), new NamedWriteableRegistry(List.of()));
                var psi = new PlanStreamInput(
                    in,
                    in.namedWriteableRegistry(),
                    EsqlTestUtils.TEST_CFG,
                    new SerializationTestUtils.TestNameIdMapper()
                )
            ) {
                psi.setTransportVersion(TransportVersion.current());
                return EsField.readFrom(psi);
            }
        }
    }
}
