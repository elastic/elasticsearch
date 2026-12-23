/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar;

import org.apache.lucene.store.DataOutput;
import org.elasticsearch.columnar.indexed.IndexedColumnMetadata;
import org.elasticsearch.columnar.numeric.NumericColumnMetadata;
import org.elasticsearch.columnar.string.StringColumnMetadata;
import org.elasticsearch.columnar.substrate.DiskSpans;
import org.elasticsearch.lucene.store.DocValuesDiskUsage;

import java.io.IOException;

/**
 * What one column records in the meta stream so it can be reopened. Each column type has its own shape;
 * this is the seam the format-level write and read dispatch holds them by.
 *
 * <p>Sealed so that dispatch is a pattern switch the compiler checks for exhaustiveness: a new column type
 * fails to compile until every dispatch handles it, rather than needing a cast or a null-per-type union.
 */
public sealed interface ColumnMetadata permits NumericColumnMetadata, StringColumnMetadata, IndexedColumnMetadata {

    /**
     * Writes this column's metadata in the layout of {@code formatVersion}; the matching {@code readFrom} on the
     * implementation reads it back from a file of that version.
     */
    void writeTo(DataOutput out, FormatVersion formatVersion) throws IOException;

    /** Adds the byte ranges of the segment files that hold this column, apart from its entry in the metadata file, to {@code spans}. */
    void addSpans(DiskSpans spans);

    /**
     * Reports the on-disk size of this column to {@code visitor}, apart from the column's entry in the metadata file.
     *
     * @return {@code false}, without calling the visitor, if the metadata does not record the length of every part, as
     *         when it was written in a format version before {@link FormatVersion#VERSION_VALUES_LENGTH}
     */
    default boolean visitDiskUsage(DocValuesDiskUsage.Visitor visitor) {
        final DiskSpans spans = new DiskSpans();
        addSpans(spans);
        if (spans.isComplete() == false) {
            return false;
        }
        visitor.docValuesData("data", spans.bytes(DiskSpans.File.DATA));
        visitor.docValuesData("addressing", spans.bytes(DiskSpans.File.ADDRESSING));
        visitor.docValuesData("lengths", spans.bytes(DiskSpans.File.LENGTHS));
        visitor.docValuesData("navigation", spans.bytes(DiskSpans.File.NAVIGATION));
        visitor.docValuesSkipperData(spans.bytes(DiskSpans.File.SKIP));
        // Only an indexed column has them, so other columns report the components they always have.
        if (spans.bytes(DiskSpans.File.TERMS) > 0) {
            visitor.docValuesData("terms", spans.bytes(DiskSpans.File.TERMS));
        }
        if (spans.bytes(DiskSpans.File.POSTINGS) > 0) {
            visitor.docValuesData("postings", spans.bytes(DiskSpans.File.POSTINGS));
        }
        return true;
    }
}
