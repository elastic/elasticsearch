/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.mapper;

import org.elasticsearch.sourcebatch.SourceSchema;
import org.elasticsearch.test.ESTestCase;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

public class RangeEscfSchemaTests extends ESTestCase {

    public void testFields() {
        boolean includeLower = randomBoolean();
        boolean includeUpper = randomBoolean();
        SourceSchema schema = new SourceSchema();
        int event = schema.appendNonLeaf("event", 0);
        RangeEscfSchema range = schema.getSubSchema(event, "duration", RangeEscfSchema.factory(includeLower, includeUpper));
        assertThat(schema.leafCount(), equalTo(2));
        assertThat(schema.getFullPath(range.lowerColIdx()), equalTo("event.duration." + (includeLower ? "gte" : "gt")));
        assertThat(schema.getFullPath(range.upperColIdx()), equalTo("event.duration." + (includeUpper ? "lte" : "lt")));
    }

    /** A schema caches a sub-schema by its factory, so the same bounds have to come with the same factory. */
    public void testSameBoundsShareTheirFields() {
        boolean includeLower = randomBoolean();
        boolean includeUpper = randomBoolean();
        SourceSchema schema = new SourceSchema();
        RangeEscfSchema range = schema.getSubSchema(0, "duration", RangeEscfSchema.factory(includeLower, includeUpper));
        assertThat(schema.getSubSchema(0, "duration", RangeEscfSchema.factory(includeLower, includeUpper)), sameInstance(range));
        assertThat(schema.leafCount(), equalTo(2));
    }

    public void testFieldNames() {
        assertThat(RangeEscfSchema.lowerField(true), equalTo("gte"));
        assertThat(RangeEscfSchema.lowerField(false), equalTo("gt"));
        assertThat(RangeEscfSchema.upperField(true), equalTo("lte"));
        assertThat(RangeEscfSchema.upperField(false), equalTo("lt"));
    }
}
