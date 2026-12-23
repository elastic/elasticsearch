/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar;

/**
 * The on-disk wire format version stamped into every ColumNAR segment file.
 *
 * <p>{@link org.elasticsearch.columnar.substrate.ColumnarCodecUtil#checkHeader} rejects files
 * outside {@code [BASELINE, CURRENT]} with a Lucene-typed exception before any data is read.
 * The returned {@link FormatVersion} is then passed into every {@code readFrom} method, which
 * branches on a named constant to read fields added in a later layout version:
 * <pre>{@code
 * if (formatVersion.onOrAfter(FormatVersion.VERSION_SKIP_INDEX_PLAIN)) {
 *     skipper = Plain.Skipper.readOptionally(in, numValues, formatVersion);
 * }
 * }</pre>
 *
 * <h2>When to bump</h2>
 * Bump {@link #CURRENT} on layout changes: a new field in {@code readFrom}, different block
 * framing, a different offset-table encoding. Those parse silently and return wrong values on an
 * old reader; a header bump turns that into
 * {@link org.apache.lucene.index.IndexFormatTooNewException} at segment open. Id additions do not
 * require a bump: an unknown id already throws {@code IllegalArgumentException} at first field
 * access, which is loud enough. The {@code INDEXED} field type was added that way: a reader that does not know it fails when
 * it opens the segment, and a segment without an indexed column is unchanged on disk.
 *
 * <h2>How to introduce the next format version</h2>
 * <ol>
 *   <li>Declare {@code public static final FormatVersion DESCRIPTIVE_NAME = new FormatVersion(N)}.
 *   <li>Update {@link #CURRENT} to point at the new constant.
 *   <li>Branch on {@code formatVersion.onOrAfter(DESCRIPTIVE_NAME)} in the affected
 *       {@code readFrom} methods.
 *   <li>Register the new id in the relevant registry (field types, numeric transforms and terminals,
 *       block-byte codecs, skip-index codecs).
 *   <li>Extend the documents of {@code ColumnarFormatVersionRoundTripTests}, which writes and reads back every version, to
 *       cover what the new version changes.
 * </ol>
 */
public record FormatVersion(int version) {

    /** First shipped format: numeric long/double columns, adaptive pipeline, multi-level skip index. */
    public static final FormatVersion BASELINE = new FormatVersion(0);

    /**
     * A plain string column's metadata records whether it wrote the bounds of the values each chunk owns to the skip
     * index: a presence byte, followed by the location of those bounds when it is {@code 1}. {@link #BASELINE} metadata
     * has neither, so a plain column read from it has no such bounds.
     */
    public static final FormatVersion VERSION_SKIP_INDEX_PLAIN = new FormatVersion(1);

    /**
     * The metadata records how many bytes each of its blocks of values occupies in the data file, which it kept only the
     * start of before: the values of a numeric column, the values of a block sequence, and the chunks of a chunked byte
     * stream. A reader of older metadata does not know them, so it cannot say how much disk those parts use without reading
     * them.
     */
    public static final FormatVersion VERSION_VALUES_LENGTH = new FormatVersion(2);

    /**
     * The integration drops nulls before they reach the codec, so a string column holds no null slot and its metadata records
     * no null count. An index writes all of its segments in one version, so a merge into this version never meets a null slot,
     * and writing one throws.
     */
    public static final FormatVersion VERSION_NO_NULL_SLOTS = new FormatVersion(3);

    /** The length a reader reports for a part whose length the metadata of its format version does not record. */
    public static final long UNKNOWN_LENGTH = -1;

    /**
     * A dictionary column's metadata records, after its escape ranks, whether the Bloom filters of its escaped values are
     * in the skip index, and where. A column with escapes may then keep the bounds of its ordinals, which an older reader
     * would take to hold no escape. Membership filters on plain chunks are written at this version too. {@link #BASELINE}
     * and {@link #VERSION_SKIP_INDEX_PLAIN} metadata have none of this.
     */
    public static final FormatVersion VERSION_MEMBERSHIP_FILTER = new FormatVersion(4);

    /**
     * The metadata of a plain string column has a second skipper slot, for the bounds of each chunk of a column that is
     * not in order. A {@link #VERSION_MEMBERSHIP_FILTER} reader does not read that field.
     */
    public static final FormatVersion VERSION_PLAIN_CHUNK_RANGES = new FormatVersion(5);

    /**
     * The metadata of a plain string column holds a count and a list of skip regions, one per kind, in place of the two
     * skipper slots, so a new kind of region needs no new field. A {@link #VERSION_PLAIN_CHUNK_RANGES} reader does not read
     * the list.
     */
    public static final FormatVersion VERSION_PLAIN_SKIP_LIST = new FormatVersion(6);

    /** The layout a new segment is written in. */
    public static final FormatVersion CURRENT = VERSION_PLAIN_SKIP_LIST;

    public FormatVersion {
        if (version < 0) {
            throw new IllegalArgumentException("format version must be non-negative, got: " + version);
        }
    }

    /**
     * Returns {@code true} if this version is greater than or equal to {@code other}.
     */
    public boolean onOrAfter(final FormatVersion other) {
        return this.version >= other.version;
    }
}
