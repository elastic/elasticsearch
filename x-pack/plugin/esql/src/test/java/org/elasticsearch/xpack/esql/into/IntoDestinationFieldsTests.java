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

    public void testMappedField() {
        assertTrue(fields().isMappedExplicitly("n"));
    }

    public void testFieldOfAnObjectIsFoundByItsDottedName() {
        assertTrue(fields().isMappedExplicitly("o.p"));
    }

    public void testFieldOfAnObjectWithoutSubobjectsIsFoundByItsDottedName() {
        assertTrue(fields().isMappedExplicitly("flat.metrics.count"));
    }

    // Where dotted names are expanded, the mapper takes a trailing dot for no dot at all
    public void testColumnWithATrailingDotIsTheMappedField() {
        assertTrue(fields().isMappedExplicitly("n."));
        assertTrue(fields().isMappedExplicitly("o.p."));
    }

    // A strict columnar index does not expand dotted names either, though its mapping does not say subobjects: false
    public void testColumnWithATrailingDotIsNotTheMappedFieldInAStrictColumnarIndex() {
        IndexMetadata index = IndexMetadata.builder("dest")
            .settings(indexSettings(IndexVersion.current(), 1, 0).put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()))
            .putMapping(MAPPING)
            .build();
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault()).put(index, false).build();
        IntoDestinationFields fields = IntoDestinationFields.of(project, "dest");
        assertTrue(fields.isMappedExplicitly("n"));
        assertFalse(fields.isMappedExplicitly("n."));
    }

    // Without subobjects the name is kept as it is, so "n." is another field than "n", which dynamic mapping would add
    public void testColumnWithATrailingDotIsNotTheMappedFieldWithoutSubobjects() {
        IntoDestinationFields fields = fieldsWithoutSubobjects();
        assertTrue(fields.isMappedExplicitly("n"));
        assertFalse(fields.isMappedExplicitly("n."));
        assertTrue(fields.isMappedExplicitly("metrics.count"));
        assertFalse(fields.isMappedExplicitly("metrics.count."));
    }

    public void testFieldThatDynamicMappingWouldAddIsNotMapped() {
        IntoDestinationFields fields = fields();
        assertFalse(fields.isMappedExplicitly("other"));
        assertFalse(fields.isMappedExplicitly("o.other"));
        assertFalse(fields.isMappedExplicitly("n.deeper"));
        assertFalse(fields.isMappedExplicitly("flat.metrics"));
        assertFalse(fields.isMappedExplicitly("flat.metrics.other"));
    }

    public void testMissingDestinationHasNoMappedField() {
        ProjectMetadata project = ProjectMetadata.builder(randomProjectIdOrDefault()).put(index("dest"), false).build();
        assertFalse(IntoDestinationFields.of(project, "missing").isMappedExplicitly("n"));
    }

    public void testDataStreamIsReadThroughItsWriteIndex() {
        assertTrue(dataStreamFields(false).isMappedExplicitly("n"));
    }

    // A write through an alias does not trigger the lazy rollover of the stream, so it goes to the current write index
    public void testDataStreamAliasIsReadThroughTheWriteIndexEvenWhenTheStreamRollsOverOnWrite() {
        assertTrue(dataStreamFields(true, "logs-alias").isMappedExplicitly("n"));
    }

    // The write creates a new backing index first, so the current write index says nothing about the mapping of the one written to
    public void testDataStreamDueToRollOverOnWriteHasNoMappedField() {
        assertFalse(dataStreamFields(true).isMappedExplicitly("n"));
    }
}
