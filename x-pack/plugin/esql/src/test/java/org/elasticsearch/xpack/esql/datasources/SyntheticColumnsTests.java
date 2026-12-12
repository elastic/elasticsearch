/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;

import static org.hamcrest.Matchers.equalTo;

public class SyntheticColumnsTests extends ESTestCase {

    /** The reader's row-position column has the type and nullability of the optimizer's attribute. */
    public void testRowPositionAttributeMatchesKind() {
        DatasetField reader = SyntheticColumns.newRowPositionAttribute();
        MetadataAttribute optimizer = SyntheticColumns.newRowPositionMetadataAttribute(Source.EMPTY);

        assertThat(reader.name(), equalTo(ColumnExtractor.ROW_POSITION_COLUMN));
        assertThat(reader.dataType(), equalTo(SyntheticColumns.Kind.ROW_POSITION.dataType()));
        assertTrue(reader.nullable());
        assertThat(reader.dataType(), equalTo(optimizer.dataType()));
        assertThat(reader.nullable(), equalTo(optimizer.nullable() == Nullability.TRUE));
    }
}
