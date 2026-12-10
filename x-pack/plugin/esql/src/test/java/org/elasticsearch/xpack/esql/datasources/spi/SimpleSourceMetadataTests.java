/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;

public class SimpleSourceMetadataTests extends ESTestCase {

    private static final List<Attribute> SCHEMA = List.of(
        new ReferenceAttribute(Source.EMPTY, null, "id", DataType.LONG, Nullability.FALSE, null, false),
        new ReferenceAttribute(Source.EMPTY, null, "items", DataType.UNSUPPORTED, Nullability.TRUE, null, false)
    );

    private static final DatasetField ITEMS = new DatasetField(
        "items",
        DataType.UNSUPPORTED,
        Nullability.TRUE,
        true,
        Map.of("sku", DatasetField.value("sku", DataType.KEYWORD, Nullability.TRUE)),
        null
    );

    public void testColumnsDefaultToTheSchema() {
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(SCHEMA, "parquet", "s3://b/f.parquet");

        assertEquals(DatasetField.valuesOf(SCHEMA), metadata.columns());
    }

    /** Columns given to the metadata are what it reports, and copies made for warnings or widening keep them. */
    public void testColumnsSurviveCopies() {
        List<DatasetField> columns = List.of(DatasetField.value("id", DataType.LONG, Nullability.FALSE), ITEMS);
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(SCHEMA, "parquet", "s3://b/f.parquet").withColumns(columns);

        assertEquals(columns, metadata.columns());
        assertEquals(columns, metadata.withWarnings(List.of("w")).columns());
        assertEquals(columns, metadata.withWidenedColumns(List.of()).columns());
    }

    public void testColumnsMustDescribeTheSchema() {
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(SCHEMA, "parquet", "s3://b/f.parquet");

        IllegalArgumentException tooFew = expectThrows(IllegalArgumentException.class, () -> metadata.withColumns(List.of(ITEMS)));
        assertThat(tooFew.getMessage(), containsString("[1] columns for a schema of [2]"));

        IllegalArgumentException misplaced = expectThrows(
            IllegalArgumentException.class,
            () -> metadata.withColumns(List.of(ITEMS, DatasetField.value("id", DataType.LONG, Nullability.FALSE)))
        );
        assertThat(misplaced.getMessage(), containsString("column [items] at position [0] describes schema column [id]"));
    }
}
