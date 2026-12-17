/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DictionaryPage;
import org.apache.parquet.column.page.PageReader;

/**
 * The pages of a column chunk, for a caller that reads a page while it still decodes the ones before. A reader that reuses a
 * buffer from page to page keeps the earlier pages' bytes until it is told they are done with.
 */
interface ReadAheadPages extends PageReader {

    /** As {@link #readPage}, leaving the bytes of the pages read before as they are. */
    DataPage readPageKeepingEarlier();

    /** The caller is done with the earliest page that {@link #readPageKeepingEarlier} kept. */
    void releaseEarliest();

    /** The caller is done with every page but the last one read. */
    void releaseEarlier();

    /** {@code pages} itself when it is one, and otherwise a reader whose pages each have bytes of their own. */
    static ReadAheadPages of(PageReader pages) {
        return pages instanceof ReadAheadPages ahead ? ahead : new OwnBytes(pages);
    }

    /** Pages that each keep their own bytes, so reading one never overwrites another. */
    record OwnBytes(PageReader pages) implements ReadAheadPages {
        @Override
        public DataPage readPageKeepingEarlier() {
            return pages.readPage();
        }

        @Override
        public void releaseEarliest() {}

        @Override
        public void releaseEarlier() {}

        @Override
        public DictionaryPage readDictionaryPage() {
            return pages.readDictionaryPage();
        }

        @Override
        public long getTotalValueCount() {
            return pages.getTotalValueCount();
        }

        @Override
        public DataPage readPage() {
            return pages.readPage();
        }
    }
}
