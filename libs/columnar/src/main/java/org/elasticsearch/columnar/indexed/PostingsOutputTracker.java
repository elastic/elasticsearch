/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.indexed;

import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FilterDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.IndexOutput;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Hands out the outputs a postings writer creates, and remembers them, so where a column's postings begin and end in
 * each file is read off the outputs themselves rather than out of the format's term states. Any postings format can be
 * measured that way.
 */
final class PostingsOutputTracker extends FilterDirectory {

    private final Map<String, IndexOutput> outputs = new LinkedHashMap<>();

    PostingsOutputTracker(Directory in) {
        super(in);
    }

    @Override
    public IndexOutput createOutput(String name, IOContext context) throws IOException {
        final IndexOutput output = super.createOutput(name, context);
        outputs.put(IndexFileNames.getExtension(name), output);
        return output;
    }

    /** Where every output is now, by file extension. */
    Map<String, Long> positions() {
        final Map<String, Long> positions = new LinkedHashMap<>();
        for (Map.Entry<String, IndexOutput> entry : outputs.entrySet()) {
            positions.put(entry.getKey(), entry.getValue().getFilePointer());
        }
        return positions;
    }

    /**
     * The files that grew since {@code before}, as the ranges they grew by. A file the format only writes when it closes
     * does not grow and so has no range.
     */
    List<IndexedColumnMetadata.PostingsRange> rangesSince(Map<String, Long> before) {
        final List<IndexedColumnMetadata.PostingsRange> ranges = new ArrayList<>();
        for (Map.Entry<String, IndexOutput> entry : outputs.entrySet()) {
            final long start = before.getOrDefault(entry.getKey(), 0L);
            final long end = entry.getValue().getFilePointer();
            if (end > start) {
                ranges.add(new IndexedColumnMetadata.PostingsRange(entry.getKey(), start, end));
            }
        }
        return ranges;
    }
}
