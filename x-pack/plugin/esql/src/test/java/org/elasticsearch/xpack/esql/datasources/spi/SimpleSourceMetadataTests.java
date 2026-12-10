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

public class SimpleSourceMetadataTests extends ESTestCase {

    public void testColumns() {
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(schema(), "parquet", "s3://bucket/a.parquet");
        assertEquals(
            List.of(DatasetField.value("id", DataType.LONG, false), DatasetField.value("name", DataType.KEYWORD, true)),
            metadata.columns()
        );
    }

    /** Built once, so the resolver's repeated reads of one file's schema do not each build a list. */
    public void testColumnsBuiltOnce() {
        SimpleSourceMetadata metadata = new SimpleSourceMetadata(schema(), "parquet", "s3://bucket/a.parquet");
        assertSame(metadata.columns(), metadata.columns());
    }

    /** Two descriptions of one source are equal whatever the ids of the attributes they were made from. */
    public void testEqualityIgnoresAttributeIds() {
        SimpleSourceMetadata a = new SimpleSourceMetadata(schema(), "parquet", "s3://bucket/a.parquet");
        SimpleSourceMetadata b = new SimpleSourceMetadata(schema(), "parquet", "s3://bucket/a.parquet");
        assertNotEquals(a.schema(), b.schema());
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
    }

    public void testEqualityCoversColumnsTypeAndLocation() {
        SimpleSourceMetadata a = new SimpleSourceMetadata(schema(), "parquet", "s3://bucket/a.parquet");
        List<Attribute> retyped = List.of(
            new ReferenceAttribute(Source.EMPTY, null, "id", DataType.INTEGER, Nullability.FALSE, null, false),
            new ReferenceAttribute(Source.EMPTY, null, "name", DataType.KEYWORD, Nullability.TRUE, null, false)
        );
        List<Attribute> nullable = List.of(
            new ReferenceAttribute(Source.EMPTY, null, "id", DataType.LONG, Nullability.TRUE, null, false),
            new ReferenceAttribute(Source.EMPTY, null, "name", DataType.KEYWORD, Nullability.TRUE, null, false)
        );
        assertNotEquals(a, new SimpleSourceMetadata(retyped, "parquet", "s3://bucket/a.parquet"));
        assertNotEquals(a, new SimpleSourceMetadata(nullable, "parquet", "s3://bucket/a.parquet"));
        assertNotEquals(a, new SimpleSourceMetadata(schema(), "csv", "s3://bucket/a.parquet"));
        assertNotEquals(a, new SimpleSourceMetadata(schema(), "parquet", "s3://bucket/b.parquet"));
    }

    /** Warnings say how a description was obtained, not what it describes, so they stay out of equality. */
    public void testEqualityIgnoresWarnings() {
        SimpleSourceMetadata a = new SimpleSourceMetadata(schema(), "parquet", "s3://bucket/a.parquet", null, null, Map.of(), Map.of());
        assertEquals(a, a.withWarnings(List.of("sampled")));
    }

    private static List<Attribute> schema() {
        return List.of(
            new ReferenceAttribute(Source.EMPTY, null, "id", DataType.LONG, Nullability.FALSE, null, false),
            new ReferenceAttribute(Source.EMPTY, null, "name", DataType.KEYWORD, Nullability.TRUE, null, false)
        );
    }
}
