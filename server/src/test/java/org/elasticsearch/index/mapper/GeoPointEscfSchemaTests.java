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

public class GeoPointEscfSchemaTests extends ESTestCase {

    public void testFields() {
        SourceSchema schema = new SourceSchema();
        int host = schema.appendNonLeaf("host", 0);
        GeoPointEscfSchema point = schema.getSubSchema(host, "location", GeoPointEscfSchema.FACTORY);
        assertThat(schema.leafCount(), equalTo(2));
        assertThat(schema.getFullPath(point.latColIdx()), equalTo("host.location.lat"));
        assertThat(schema.getFullPath(point.lonColIdx()), equalTo("host.location.lon"));
    }
}
