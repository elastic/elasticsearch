/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.test.ESTestCase;

public class IntoDestinationFieldsTests extends ESTestCase {
    private static final String MAPPING = """
        {
          "properties": {
            "n": { "type": "unsigned_long" },
            "o": { "properties": { "p": { "type": "unsigned_long" } } }
          }
        }""";

    private static ProjectMetadata project() {
        IndexMetadata index = IndexMetadata.builder("dest")
            .settings(indexSettings(IndexVersion.current(), 1, 0))
            .putMapping(MAPPING)
            .build();
        return ProjectMetadata.builder(randomProjectIdOrDefault()).put(index, false).build();
    }

    public void testMappedField() {
        assertTrue(IntoDestinationFields.isMappedExplicitly(project(), "dest", "n"));
    }

    public void testFieldOfAnObjectIsFoundByItsDottedName() {
        assertTrue(IntoDestinationFields.isMappedExplicitly(project(), "dest", "o.p"));
    }

    public void testFieldThatDynamicMappingWouldAddIsNotMapped() {
        assertFalse(IntoDestinationFields.isMappedExplicitly(project(), "dest", "other"));
        assertFalse(IntoDestinationFields.isMappedExplicitly(project(), "dest", "o.other"));
        assertFalse(IntoDestinationFields.isMappedExplicitly(project(), "dest", "n.deeper"));
    }

    public void testMissingDestinationHasNoMappedField() {
        assertFalse(IntoDestinationFields.isMappedExplicitly(project(), "missing", "n"));
    }
}
