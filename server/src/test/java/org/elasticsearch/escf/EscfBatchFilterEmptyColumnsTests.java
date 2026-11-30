/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.sourcebatch.SourceBatch;
import org.elasticsearch.sourcebatch.SourceSchema;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * {@link EscfBatch#filterEmptyColumns()} on the partitions of one encoder, which share a schema as the shards of a bulk do.
 */
public class EscfBatchFilterEmptyColumnsTests extends ESTestCase {

    public void testBatchWithoutEmptyColumnsIsReturnedAsIs() throws IOException {
        try (EscfEncoder encoder = new EscfEncoder()) {
            add(encoder, 0, "{\"a\":1,\"o\":{\"b\":\"x\"}}");
            // an explicit null is a value of the column, a missing field is not
            add(encoder, 0, "{\"a\":null}");
            try (EscfBatch batch = encoder.buildPartition(0)) {
                assertSame(batch, batch.filterEmptyColumns());
            }
        }
    }

    public void testDropsColumnsThatOnlyOtherPartitionHasValuesFor() throws IOException {
        try (EscfEncoder encoder = new EscfEncoder()) {
            final boolean otherPartitionFirst = randomBoolean();
            final String other = "{\"only1\":true,\"shared\":{\"x\":1,\"only1\":\"s\"},\"obj1\":{\"deep\":{\"v\":[1,2]}}}";
            if (otherPartitionFirst) {
                add(encoder, 1, other);
            }
            add(encoder, 0, "{\"a\":1,\"shared\":{\"x\":2}}");
            add(encoder, 0, "{\"a\":null,\"only0\":\"y\"}");
            if (otherPartitionFirst == false) {
                add(encoder, 1, other);
            }
            try (EscfBatch batch = encoder.buildPartition(0)) {
                assertEquals(6, batch.columnCount());
                final EscfBatch filtered = batch.filterEmptyColumns();
                assertNotSame(batch, filtered);
                assertEquals(2, filtered.docCount());

                // the leaves that are left keep their order
                final List<String> expectedPaths = fullPaths(batch.schema());
                expectedPaths.removeAll(List.of("only1", "shared.only1", "obj1.deep.v"));
                assertEquals(3, expectedPaths.size());
                assertEquals(expectedPaths, fullPaths(filtered.schema()));
                assertEquals(3, filtered.columnCount());

                // root and [shared]: the objects that only the other partition has are gone
                assertEquals(2, filtered.schema().nonLeafCount());
                assertEquals(-1, filtered.schema().findNonLeaf("obj1", 0));

                final List<String> sourcePaths = fullPaths(batch.schema());
                for (int leaf = 0; leaf < filtered.columnCount(); leaf++) {
                    assertSame(batch.column(sourcePaths.indexOf(expectedPaths.get(leaf))), filtered.column(leaf));
                }

                // the view has bytes of its own, without the dropped columns
                assertArrayEquals(batch.rowSizesInBytes(), filtered.rowSizesInBytes());
                try (EscfBatch parsed = EscfBatch.parse(filtered.data(), () -> {})) {
                    assertEquals(expectedPaths, fullPaths(parsed.schema()));
                    assertEquals(2, parsed.docCount());
                    assertArrayEquals(batch.rowSizesInBytes(), parsed.rowSizesInBytes());
                }

                final SourceBatch slice = filtered.slice(1, 2);
                assertEquals(1, slice.docCount());
                assertEquals(expectedPaths, fullPaths(slice.schema()));
            }
        }
    }

    public void testDropsAllColumns() throws IOException {
        try (EscfEncoder encoder = new EscfEncoder()) {
            add(encoder, 1, "{\"a\":1,\"o\":{\"b\":\"x\"}}");
            final int docCount = between(1, 5);
            for (int i = 0; i < docCount; i++) {
                add(encoder, 0, "{}");
            }
            try (EscfBatch batch = encoder.buildPartition(0)) {
                assertEquals(2, batch.columnCount());
                final EscfBatch filtered = batch.filterEmptyColumns();
                assertEquals(docCount, filtered.docCount());
                assertEquals(0, filtered.columnCount());
                assertEquals(1, filtered.schema().nonLeafCount());
            }
        }
    }

    private static void add(EscfEncoder encoder, int partition, String json) throws IOException {
        encoder.addDocument(new BytesArray(json), XContentType.JSON, partition);
    }

    private static List<String> fullPaths(SourceSchema schema) {
        final List<String> paths = new ArrayList<>();
        for (int leaf = 0; leaf < schema.leafCount(); leaf++) {
            paths.add(schema.getFullPath(leaf));
        }
        return paths;
    }
}
