/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfEncoder;
import org.elasticsearch.sourcebatch.SourceRow;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

public class BulkShardBatchTests extends ESTestCase {

    /** Reads rows in any order, as the sequential path does when it retries an item after looking ahead for mapping updates. */
    public void testRowsInAnyOrder() throws IOException {
        final int docCount = between(1, 20);
        try (EscfBatch batch = encode(docCount)) {
            final BulkShardBatch shardBatch = new BulkShardBatch(batch);
            for (int i = 0; i < 50; i++) {
                final int row = between(0, docCount - 1);
                assertEquals(row, shardBatch.row(row).getLongValue(0));
            }
        }
    }

    public void testRowIsStaleOnceALaterRowIsRead() throws IOException {
        final int docCount = between(2, 20);
        try (EscfBatch batch = encode(docCount)) {
            final BulkShardBatch shardBatch = new BulkShardBatch(batch);
            final int first = between(0, docCount - 2);
            final SourceRow stale = shardBatch.row(first);
            assertEquals(first, stale.getLongValue(0));
            shardBatch.row(between(first + 1, docCount - 1));
            expectThrows(IllegalStateException.class, () -> stale.getLongValue(0));
        }
    }

    private static EscfBatch encode(int docCount) throws IOException {
        final List<BytesReference> docs = new ArrayList<>(docCount);
        for (int i = 0; i < docCount; i++) {
            docs.add(new BytesArray("{\"id\":" + i + "}"));
        }
        return EscfEncoder.encode(docs, XContentType.JSON);
    }
}
