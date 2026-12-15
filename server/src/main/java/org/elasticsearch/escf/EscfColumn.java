/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.document.column.LongTupleCursor;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.IntsRef;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.plugins.internal.MeteringModel;
import org.elasticsearch.sourcebatch.SourceValueType;

/**
 * A view over a single ESCF leaf column, windowed to a contiguous sub-range of the column's backing data. Each kind is a subtype
 * that reads its payload in place from the column's native, possibly-paged {@link BytesReference} (plus {@link IntsRef} offsets /
 * {@link BytesRef} type vector / {@link FixedBitSet} metadata).
 *
 * <p>Values are read sequentially only: one document at a time with an {@link #cursor() EscfColumnCursor}, or a whole column with
 * the value cursors ({@link #longCursor()}, {@link #bytesRefCursor(boolean)}) and the column sweeps. Windows
 * are cut by cursors too ({@link EscfColumnCursor#slice}). There is no reader by row: each kind decodes its values in its own
 * {@link EscfColumnCursor}.
 */
public abstract class EscfColumn {

    final int docCount;

    /**
     * Validity bitset (bit set = present/valid), or {@code null} when every document is
     * present (dense). Always zero-based and covers {@code [0, docCount)} when non-null.
     */
    final FixedBitSet validity;

    /**
     * The number of present documents. The payload of every kind holds values for the present documents only, in document order,
     * so a value is addressed by the number of present documents before it (see {@link EscfColumnCursor}).
     */
    final int valueCount;

    /** @param valueCount the number of present documents, which each kind knows from its payload or is given */
    EscfColumn(int docCount, FixedBitSet validity, int valueCount) {
        if (docCount >= DocIdSetIterator.NO_MORE_DOCS) {
            throw new IllegalArgumentException(
                "docCount " + docCount + " must be less than DocIdSetIterator.NO_MORE_DOCS (" + DocIdSetIterator.NO_MORE_DOCS + ")"
            );
        }
        assert validity == null || validity.length() == docCount : "validity length " + validity.length() + " != docCount " + docCount;
        assert valueCount == (validity == null ? docCount : validity.cardinality())
            : valueCount + " values for " + (validity == null ? docCount : validity.cardinality()) + " present documents";
        this.docCount = docCount;
        this.validity = validity;
        this.valueCount = valueCount;
    }

    /** The column kind (see {@link EscfColumnKind}). */
    public abstract byte kind();

    /**
     * The kind of this column's leaf (scalar) values: this column's own {@link #kind()} for scalar
     * columns, or the element child's kind for an {@link EscfArrayColumn}.
     */
    public byte leafValueKind() {
        return kind();
    }

    /**
     * Returns this column's backing data as an {@link EscfColumnData}, reusing the existing byte
     * storage (no per-value copy). Symmetric with {@link #from(EscfColumnData)}, this enables
     * mapper code outside this package to re-wrap a source column under a different Lucene field
     * type without going through the value-at-a-time {@link EscfColumnBuilder}.
     */
    public final EscfColumnData columnData() {
        return toColumnData();
    }

    /** Builds the typed column view for {@code col}, dispatching on its kind. The fields are already native. */
    public static EscfColumn from(EscfColumnData col) {
        int docCount = col.docCount();
        int valueCount = col.valueCount();
        FixedBitSet validity = windowValidity(col.validity(), 0, docCount);
        return switch (col.kind()) {
            case EscfColumnKind.LONG -> new EscfLongColumn(docCount, validity, col.data());
            case EscfColumnKind.DOUBLE -> new EscfDoubleColumn(
                docCount,
                validity,
                col.data(),
                col.lexicalForms() == null ? null : (EscfStringColumn) from(col.lexicalForms())
            );
            case EscfColumnKind.FLOAT -> new EscfFloatColumn(docCount, validity, col.data());
            case EscfColumnKind.BOOL -> new EscfBoolColumn(docCount, validity, valueCount, windowBitSet(col.values(), 0, valueCount));
            case EscfColumnKind.STRING -> new EscfStringColumn(
                docCount,
                validity,
                col.data(),
                new IntsRef(col.offsets(), 0, valueCount + 1)
            );
            case EscfColumnKind.BINARY -> new EscfBinaryColumn(
                docCount,
                validity,
                col.data(),
                new IntsRef(col.offsets(), 0, valueCount + 1)
            );
            case EscfColumnKind.ARRAY -> new EscfArrayColumn(
                docCount,
                validity,
                from(col.child()),
                new IntsRef(col.offsets(), 0, valueCount + 1)
            );
            case EscfColumnKind.UNION -> new EscfUnionColumn(
                docCount,
                validity,
                col.typeVector(),
                new IntsRef(col.offsets(), 0, valueCount + 1),
                col.data()
            );
            default -> throw new IllegalStateException("Unknown ESCF column kind: " + EscfColumnKind.name(col.kind()));
        };
    }

    /** The number of documents in this column window (present and absent). */
    public final int docCount() {
        return docCount;
    }

    /** A forward-only cursor over this column's rows, positioned before the first one. */
    public abstract EscfColumnCursor cursor();

    /** Returns {@code true} if every document in this column is present (no validity bitset). */
    public final boolean isDense() {
        return validity == null;
    }

    /** Returns {@code true} if at least one document in this column is present. */
    public final boolean hasPresentDoc() {
        return docCount > 0 && (validity == null || validity.nextSetBit(0) != DocIdSetIterator.NO_MORE_DOCS);
    }

    /**
     * Returns {@code true} if any document in this column carries more than one value. Always
     * {@code false} for scalar columns; {@link EscfArrayColumn} and {@link EscfUnionColumn} override this. Used by
     * {@link org.elasticsearch.index.mapper.FieldMapper#mapColumnBatch} to enforce
     * {@code multi_value=false} before delegating to the field-specific implementation.
     */
    public final boolean hasMultiValueDoc() {
        return hasMultiValueDoc(true);
    }

    /**
     * As {@link #hasMultiValueDoc()}, but a {@code null} array element counts as a value only when {@code countNulls} is {@code true}.
     * An implementation may over-report, since the caller then just falls back to the row path.
     */
    public boolean hasMultiValueDoc(boolean countNulls) {
        return false;
    }

    /**
     * Returns {@code true} if any document in this column is either absent (field missing from the
     * source document) or holds an explicit JSON {@code null}. Short-circuits on the first absent
     * doc (via {@link #isDense()}); otherwise scans type bytes for {@link SourceValueType#NULL}.
     * Used by {@link org.elasticsearch.index.mapper.FieldMapper#mapColumnBatch} to enforce
     * {@code nullability=false} before delegating to the field-specific implementation.
     */
    public final boolean hasNullOrAbsentDoc() {
        if (isDense() == false) {
            return true;
        }
        final EscfColumnCursor rows = cursor();
        while (rows.next()) {
            if (rows.isNull()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Adds {@link EscfColumnCursor#sizeInBytes()} of every document to {@code sizes[row]}, in one sweep over this
     * column. This is the column-major counterpart of summing {@link EscfColumnCursor#sizeInBytes()} over the columns of
     * a row: a batch that sizes every row touches each column once instead of once per document, and
     * each subtype sizes its documents from its offsets or type vector without materializing values.
     *
     * @param sizes an array of at least {@link #docCount()} entries; only entries of present documents are changed
     */
    public abstract void addSizesInBytes(int[] sizes);

    /**
     * Adds the size {@code model} charges for every present document's value to {@code sizes[row]}, in one sweep over this
     * column.
     */
    public abstract void addMeteredSizes(long[] sizes, MeteringModel model);

    /**
     * Returns a forward-only {@link LongTupleCursor} positioned before the first row. Subtypes that
     * hold long values override this; the default throws.
     */
    public LongTupleCursor longCursor() {
        throw notA("long");
    }

    /**
     * Returns a forward-only {@link ObjectTupleCursor}{@code <BytesRef>} positioned before the first
     * row. Subtypes that hold byte-string values override this; the default throws.
     *
     * @param retainValues {@code false} to reuse a single {@link BytesRef} across the whole scan (valid
     *                     only until the next {@link ObjectTupleCursor#nextDoc()}, and allocation-free);
     *                     {@code true} to hand back a fresh {@link BytesRef} per value, for callers that
     *                     keep values past the cursor position
     */
    public ObjectTupleCursor<BytesRef> bytesRefCursor(boolean retainValues) {
        throw notA("binary");
    }

    private IllegalStateException notA(String what) {
        return new IllegalStateException("Column kind=" + EscfColumnKind.name(kind()) + " has no " + what + " values");
    }

    /**
     * Cuts the rows between two cursors of this column, {@code to} not before {@code from}. A kind whose cursors carry decoding state
     * beyond the row, such as the cursors of nested columns, cuts from that state.
     */
    abstract EscfColumn sliceInternal(EscfColumnCursor from, EscfColumnCursor to);

    abstract EscfColumnData toColumnData();

    /**
     * Extracts a {@code count}-bit window of an validity bitset (bit set = present) starting
     * at {@code base} from {@code src}, re-indexed to {@code [0, count)}. Returns {@code null} when
     * {@code src} is {@code null} (all-present / dense) or when every bit in the window is set (also
     * all-present), preserving the invariant that a {@code null} validity means every document is present.
     */
    public static FixedBitSet windowValidity(FixedBitSet src, int base, int count) {
        if (src == null) {
            return null;
        }
        FixedBitSet out = null;
        for (int i = 0; i < count; i++) {
            if (src.get(base + i)) {
                if (out != null) {
                    out.set(i);
                }
            } else {
                if (out == null) {
                    out = new FixedBitSet(count);
                    out.set(0, i); // backfill all prior docs in the window as present
                }
                // leave bit[i] clear — this doc is absent
            }
        }
        return out;
    }

    /**
     * Extracts a {@code count}-bit window starting at {@code base} from {@code src}, re-indexed to
     * {@code [0, count)}. Returns {@code null} when {@code src} is {@code null} or when no bits in the
     * window are set, preserving the invariant that a {@code null} bitset means all bits are clear.
     * Used for the BOOL {@code values} bitset (bit set = {@code true}); not for validity.
     */
    static FixedBitSet windowBitSet(FixedBitSet src, int base, int count) {
        if (src == null) {
            return null;
        }
        // src may end before the window does (the builder grows it only as far as its last true); the tail reads as clear.
        int end = Math.min(base + count, src.length());
        if (base >= end) {
            return null;
        }
        int first = src.nextSetBit(base);
        if (first >= end) {
            return null;
        }
        long[] srcWords = src.getBits();
        long[] words = new long[FixedBitSet.bits2words(count)];
        int srcBaseWord = base >>> 6;
        // Words of the window before the one holding its first set bit are all zero, so copying starts there.
        int fromWord = (first - base) >>> 6;
        int toWord = (end - base - 1) >>> 6;
        int shift = base & 63;
        if (shift == 0) {
            System.arraycopy(srcWords, srcBaseWord + fromWord, words, fromWord, toWord - fromWord + 1);
        } else {
            int lastSrcWord = (end - 1) >>> 6;
            for (int i = fromWord; i <= toWord; i++) {
                int w = srcBaseWord + i;
                long bits = srcWords[w] >>> shift;
                if (w < lastSrcWord) {
                    bits |= srcWords[w + 1] << -shift;
                }
                words[i] = bits;
            }
        }
        // Clear the bits of src past the window, which the last word picked up.
        words[toWord] &= -1L >>> -(end - base);
        return new FixedBitSet(words, count);
    }

    /**
     * Materializes the {@code count + 1} offset entries from {@code ir}'s current window into a fresh
     * {@code int[]}, subtracting the first entry so the result always starts at zero. Used when
     * serializing a windowed column back to {@link EscfColumnData}, where offsets must be
     * self-contained (not relative to a larger backing array).
     */
    static int[] rebasedOffsets(IntsRef ir, int count) {
        int base = ir.offset;
        int rebase = ir.ints[base];
        if (rebase == 0 && base == 0 && ir.ints.length == count + 1) {
            return ir.ints;
        }
        int[] out = new int[count + 1];
        for (int i = 0; i <= count; i++) {
            out[i] = ir.ints[base + i] - rebase;
        }
        return out;
    }

    /**
     * Returns a window into {@code offsets} starting at entry {@code from} and covering {@code count}
     * rows (i.e. {@code count + 1} offset entries — one fence post per row boundary).
     */
    static IntsRef sliceOffsets(IntsRef offsets, int from, int count) {
        if (from == 0 && offsets.length == count + 1) {
            return offsets;
        }
        return new IntsRef(offsets.ints, offsets.offset + from, count + 1);
    }

    /**
     * Slices {@code data} to the byte range referenced by the current window of {@code offsets}
     * ({@code [offsets[0], offsets[count])}).
     */
    static BytesReference sliceData(IntsRef offsets, BytesReference data, int count) {
        int byteFrom = intAt(offsets, 0);
        int byteTo = intAt(offsets, count);
        if (byteFrom == 0 && byteTo == data.length()) {
            return data;
        }
        return data.slice(byteFrom, byteTo - byteFrom);
    }

    /** Returns the {@code i}-th logical entry of an {@link IntsRef}, accounting for its {@code offset}. */
    static int intAt(IntsRef ir, int i) {
        return ir.ints[ir.offset + i];
    }

    /** Returns the {@code i}-th logical byte of a {@link BytesRef}, accounting for its {@code offset}. */
    static byte byteAt(BytesRef br, int i) {
        return br.bytes[br.offset + i];
    }
}
