/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.test.ESTestCase;

import java.util.List;

public class IntoDestinationFieldsTests extends ESTestCase {
    private static final String MAPPING = """
        {
          "properties": {
            "n": { "type": "unsigned_long" },
            "o": { "properties": { "p": { "type": "unsigned_long" } } },
            "flat": {
              "subobjects": false,
              "properties": { "metrics.count": { "type": "unsigned_long" } }
            }
          }
        }""";

    private static final String WITHOUT_SUBOBJECTS_MAPPING = """
        {
          "subobjects": false,
          "properties": {
            "n": { "type": "unsigned_long" },
            "metrics.count": { "type": "unsigned_long" }
          }
        }""";

    public void testMappedField() {
        assertMappedExplicitly(fields(), List.of("n"));
    }

    public void testFieldOfAnObjectIsFoundByItsDottedName() {
        assertMappedExplicitly(fields(), List.of("o.p"));
    }

    public void testFieldOfAnObjectWithoutSubobjectsIsFoundByItsDottedName() {
        assertMappedExplicitly(fields(), List.of("flat.metrics.count"));
    }

    public void testColumnWithATrailingDotIsTheMappedField() {
        assertMappedExplicitly(fields(), List.of("n.", "o.p."));
    }

    public void testColumnWithATrailingDotIsNotTheMappedFieldInAStrictColumnarIndex() {
        IndexMetadata index = IndexMetadata.builder("dest")
            .settings(indexSettings(IndexVersion.current(), 1, 0).put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()))
            .putMapping(MAPPING)
            .build();
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault()).put(index, false).build();
        IntoDestinationFields fields = IntoDestinationFields.of(project, "dest");
        assertMappedExplicitly(fields, List.of("n"));
        assertNotMappedExplicitly(fields, List.of("n."));
    }

    public void testColumnWithATrailingDotIsNotTheMappedFieldWithoutSubobjects() {
        IntoDestinationFields fields = fieldsWithoutSubobjects();
        assertMappedExplicitly(fields, List.of("n", "metrics.count"));
        assertNotMappedExplicitly(fields, List.of("n.", "metrics.count."));
    }

    public void testFieldThatDynamicMappingWouldAddIsNotMapped() {
        assertNotMappedExplicitly(fields(), List.of("other", "o.other", "n.deeper", "flat.metrics", "flat.metrics.other"));
    }

    public void testMissingDestinationHasNoMappedField() {
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault()).put(index("dest"), false).build();
        assertNotMappedExplicitly(IntoDestinationFields.of(project, "missing"), List.of("n"));
    }

    public void testDataStreamIsReadThroughItsWriteIndex() {
        assertMappedExplicitly(dataStreamFields(false), List.of("n"));
    }

    public void testDataStreamAliasIsReadThroughTheWriteIndexEvenWhenTheStreamRollsOverOnWrite() {
        assertMappedExplicitly(dataStreamFields(true, "logs-alias"), List.of("n"));
    }

    public void testDataStreamDueToRollOverOnWriteHasNoMappedField() {
        assertNotMappedExplicitly(dataStreamFields(true), List.of("n"));
    }

    private static void assertMappedExplicitly(IntoDestinationFields fields, List<String> columns) {
        for (String column : columns) {
            assertTrue("column [" + column + "] should be mapped explicitly", fields.isMappedExplicitly(column));
        }
    }

    private static void assertNotMappedExplicitly(IntoDestinationFields fields, List<String> columns) {
        for (String column : columns) {
            assertFalse("column [" + column + "] should not be mapped explicitly", fields.isMappedExplicitly(column));
        }
    }

    private static IndexMetadata index(String name, String mapping) {
        return IndexMetadata.builder(name).settings(indexSettings(IndexVersion.current(), 1, 0)).putMapping(mapping).build();
    }

    private static IndexMetadata index(String name) {
        return index(name, MAPPING);
    }

    private static IntoDestinationFields fields() {
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault()).put(index("dest"), false).build();
        return IntoDestinationFields.of(project, "dest");
    }

    private static IntoDestinationFields fieldsWithoutSubobjects() {
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault())
            .put(index("dest", WITHOUT_SUBOBJECTS_MAPPING), false)
            .build();
        return IntoDestinationFields.of(project, "dest");
    }

    private static IntoDestinationFields dataStreamFields(boolean rolloverOnWrite) {
        return dataStreamFields(rolloverOnWrite, "logs");
    }

    private static IntoDestinationFields dataStreamFields(boolean rolloverOnWrite, String target) {
        IndexMetadata backingIndex = index(DataStream.getDefaultBackingIndexName("logs", 1));
        DataStream dataStream = DataStream.builder(
            "logs",
            DataStream.DataStreamIndices.backingIndicesBuilder(List.of(backingIndex.getIndex())).setRolloverOnWrite(rolloverOnWrite).build()
        ).build();
        ProjectMetadata.Builder project = ProjectMetadata.builder(randomProjectIdOrDefault()).put(backingIndex, false).put(dataStream);
        project.put("logs-alias", "logs", true, null);
        return IntoDestinationFields.of(project.build(), target);
    }
}
