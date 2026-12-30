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
import org.elasticsearch.core.Nullable;
import org.elasticsearch.plugins.internal.MeteringModel;
import org.elasticsearch.sourcebatch.ArrayReader;
import org.elasticsearch.sourcebatch.KeyValueReader;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.Text;

/**
 * A direct-access view over a single ESCF leaf column, windowed to a contiguous sub-range
 * of the column's backing data. Each kind is a subtype that reads its payload in place from
 * the column's native, possibly-paged {@link BytesReference} (plus {@link IntsRef} offsets /
 * {@link BytesRef} type vector / {@link FixedBitSet} metadata).
 */
public abstract class EscfColumn {

    final int docCount;

    /**
     * Validity bitset (bit set = present/valid), or {@code null} when every document is
     * present (dense). Always zero-based and covers {@code [0, docCount)} when non-null.
     */
    final FixedBitSet validity;

    /**
     * The {@link SourceValueType} of every present row when the column's kind fixes it, or {@link SourceValueType#NONE} when the
     * type differs from row to row (BOOL, UNION). Lets {@link EscfColumnCursor#typeByte()} answer without a virtual call.
     */
    final byte constantTypeByte;

    /**
     * The pages of the column's payload, gathered by the first {@link #dataCursor} and shared by every later one.
     * We use this, as we need the ability to copy cursors into the data, which BytesRefIterator on BytesReference does not offer.
     * Every column, slices included, gathers its own pages, as we assume a payload typically has few of them. Should that turn
     * out otherwise, we should allow slicing {@link BytesReferenceCursor.Pages} directly, so slices share their parent's pages.
     */
    private BytesReferenceCursor.Pages dataPages;

    EscfColumn(int docCount, FixedBitSet validity, byte constantTypeByte) {
        if (docCount >= DocIdSetIterator.NO_MORE_DOCS) {
            throw new IllegalArgumentException(
                "docCount " + docCount + " must be less than DocIdSetIterator.NO_MORE_DOCS (" + DocIdSetIterator.NO_MORE_DOCS + ")"
            );
        }
        assert validity == null || validity.length() == docCount : "validity length " + validity.length() + " != docCount " + docCount;
        this.docCount = docCount;
        this.validity = validity;
        this.constantTypeByte = constantTypeByte;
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
            case EscfColumnKind.BOOL -> new EscfBoolColumn(docCount, validity, windowBitSet(col.values(), 0, docCount));
            case EscfColumnKind.STRING -> new EscfStringColumn(docCount, validity, col.data(), new IntsRef(col.offsets(), 0, docCount + 1));
            case EscfColumnKind.BINARY -> new EscfBinaryColumn(docCount, validity, col.data(), new IntsRef(col.offsets(), 0, docCount + 1));
            case EscfColumnKind.ARRAY -> new EscfArrayColumn(
                docCount,
                validity,
                from(col.child()),
                new IntsRef(col.offsets(), 0, docCount + 1)
            );
            case EscfColumnKind.UNION -> new EscfUnionColumn(
                docCount,
                validity,
                col.typeVector(),
                new IntsRef(col.offsets(), 0, docCount + 1),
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

    /** The column's payload, or {@code null} for kinds whose values are not stored in one (BOOL, ARRAY). */
    @Nullable
    abstract BytesReference payload();

    /**
     * A new cursor over this column's {@link #payload()}: the pages it walks are gathered once per column. Two threads that make
     * the first cursor at the same time may both gather them, which is harmless as {@link BytesReferenceCursor.Pages} is
     * immutable.
     */
    final BytesReferenceCursor dataCursor() {
        BytesReferenceCursor.Pages pages = dataPages;
        if (pages == null) {
            final BytesReference payload = payload();
            assert payload != null : EscfColumnKind.name(kind()) + " columns have no payload";
            pages = BytesReferenceCursor.Pages.of(payload);
            dataPages = pages;
        }
        return pages.cursor();
    }

    final boolean isAbsent(int row) {
        if (row < 0 || row >= docCount) {
            return true;
        }
        // validity is always null (all-present) or a FixedBitSet covering [0, docCount), so no length guard needed.
        // A set bit means present; a clear bit or null means all-present (dense).
        return validity != null && validity.get(row) == false;
    }

    /** Returns {@code true} if the document at {@code row} is present (has a value). */
    public final boolean isPresent(int row) {
        return isAbsent(row) == false;
    }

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
        if (constantTypeByte != SourceValueType.NONE) {
            // A column of a single type holds no nulls
            return false;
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
     * Returns the {@link SourceValueType} byte for document {@code row}. Returns
     * {@link SourceValueType#ABSENT} when the row is out of bounds or absent.
     */
    public final byte getTypeByte(int row) {
        if (row < 0 || row >= docCount || isAbsent(row)) {
            return SourceValueType.ABSENT;
        }
        return typeByteForPresent(row);
    }

    /** The {@link SourceValueType} byte for document {@code row}, which is known to be present. */
    abstract byte typeByteForPresent(int row);

    /**
     * The size in bytes of document {@code row}'s value in this column, as a proxy for the bytes the
     * value took in the original source: the payload length of a variable-length value, the element
     * sizes of a columnar array, {@link SourceValueType#elemDataSize} for a fixed-width scalar, and
     * {@code 0} for an absent, null or boolean value. {@link #addSizesInBytes} sums the same number
     * for every document in one column sweep, so both must apply exactly the same formula.
     */
    public abstract int sizeInBytes(int row);

    /**
     * Adds {@link #sizeInBytes(int)} of every document to {@code sizes[row]}, in one sweep over this
     * column. This is the column-major counterpart of summing {@code sizeInBytes(row)} over the columns of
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

    /** Returns {@code true} if document {@code row} holds an explicit JSON {@code null}. */
    public final boolean isNull(int row) {
        return getTypeByte(row) == SourceValueType.NULL;
    }

    // Typed value getters — default to throwing; subtypes override what they support.

    /** Returns the boolean value at {@code row}. The column kind must be {@link EscfColumnKind#BOOL}. */
    public boolean getBooleanValue(int row) {
        throw notA("boolean");
    }

    /** Returns the long value at {@code row}. The column kind must be {@link EscfColumnKind#LONG}. */
    public long getLongValue(int row) {
        throw notA("long");
    }

    /** Returns the double value at {@code row}. The column kind must be {@link EscfColumnKind#DOUBLE}. */
    public double getDoubleValue(int row) {
        throw notA("double");
    }

    /**
     * Narrows {@link #getLongValue} to an {@code int}, throwing if out of range.
     * Valid for {@link EscfColumnKind#UNION} columns whose row type is {@link org.elasticsearch.sourcebatch.SourceValueType#INT}.
     */
    public int getIntValue(int row) {
        return Math.toIntExact(getLongValue(row));
    }

    /**
     * Narrows {@link #getDoubleValue} to a {@code float}.
     * Valid for {@link EscfColumnKind#UNION} columns whose row type is {@link org.elasticsearch.sourcebatch.SourceValueType#FLOAT}.
     */
    public float getFloatValue(int row) {
        return (float) getDoubleValue(row);
    }

    /**
     * Returns the string value at {@code row}. The column kind must be {@link EscfColumnKind#STRING} or
     * {@link EscfColumnKind#DOUBLE}; a DOUBLE column answers with the value's stored spelling when it has one and
     * with its canonical {@code Double.toString} rendering otherwise. A union answers the same way for a row that is a
     * double: with the spelling of a {@link org.elasticsearch.sourcebatch.SourceValueType#DOUBLE_TEXT} row.
     */
    public Text getStringValue(int row) {
        throw notA("string");
    }

    /** The payload length in bytes of document {@code row}'s value; only a string or binary column has one. */
    public int getValueLength(int row) {
        throw notA("variable-length");
    }

    /** Returns the binary value at {@code row}. The column kind must be {@link EscfColumnKind#BINARY}. */
    public BytesRef getBinaryValue(int row) {
        throw notA("binary");
    }

    /** Returns the array value at {@code row}. The column kind must be {@link EscfColumnKind#ARRAY}. */
    public ArrayReader getArrayValue(int row) {
        throw notA("array");
    }

    /**
     * The number elements of the array at {@code row} narrowed to floats, read in bulk, or {@code null} when this column does not
     * keep that array as a run of numbers, as only an {@link EscfColumnKind#ARRAY} column of a {@code LONG}, {@code DOUBLE} or
     * {@code FLOAT} element kind does, or when the array does not have exactly {@code length} elements. Callers that get
     * {@code null} read the array element by element with {@link #getArrayValue}, which can stop at the first element past what
     * they expect, so an overlong array is never decoded, or allocated for, in full.
     *
     * <p>A double element narrows with a cast, as {@code (float) getArrayValue(row).doubleValue()} would: exact for the elements
     * an encoder parsed as floats, and otherwise rounded a second time (see {@link org.elasticsearch.sourcebatch.FloatNarrowing}).
     */
    @Nullable
    public float[] numericArrayAsFloats(int row, int length) {
        return null;
    }

    /** Returns the key-value reader at {@code row}. The column kind must be a key-value type. */
    public KeyValueReader getKeyValue(int row) {
        throw notA("key-value");
    }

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
     * Returns a view over the rows from the one {@code from} stands on, or from the start of the column if it is {@code null}, up
     * to, not including, the one {@code to} stands on, sharing this column's data. Both are cursors of this column that have moved
     * onto a row or past the last one, and {@code from} is not past {@code to}, as {@link EscfColumnCursor#slice} ensures. Taking
     * cursors rather than row numbers lets a kind cut its data where the cursors' decoding state is, without looking a row up.
     */
    abstract EscfColumn sliceInternal(@Nullable EscfColumnCursor from, EscfColumnCursor to);

    abstract EscfColumnData toColumnData();

    /**
     * Extracts a {@code count}-bit window of an validity bitset (bit set = present) starting
     * at {@code base} from {@code src}, re-indexed to {@code [0, count)}. Returns {@code null} when
     * {@code src} is {@code null} (all-present / dense) or when every bit in the window is set (also
     * all-present), preserving the invariant that a {@code null} validity means every document is present.
     */
    public static FixedBitSet windowValidity(FixedBitSet src, int base, int count) {
        if (src == null || count == 0) {
            return null;
        }
        // Bits of the window past the end of src read as clear (absent).
        int end = Math.min(base + count, src.length());
        if (end - base == count && src.nextClearBit(base, end) >= end) {
            return null;
        }
        if (base >= end) {
            return new FixedBitSet(count);
        }
        return copyWindow(src, base, count, end, 0);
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
        // Words of the window before the one holding its first set bit are all zero, so copying starts there.
        return copyWindow(src, base, count, end, (first - base) >>> 6);
    }

    /**
     * Copies bits {@code [base, end)} of {@code src} into a new {@code count}-bit set, re-indexed to start at zero, starting
     * at word {@code fromWord} of the window; earlier words, and the bits from {@code end - base} on, are left clear.
     * Requires {@code base < end <= min(base + count, src.length())}.
     */
    private static FixedBitSet copyWindow(FixedBitSet src, int base, int count, int end, int fromWord) {
        long[] srcWords = src.getBits();
        long[] words = new long[FixedBitSet.bits2words(count)];
        int srcBaseWord = base >>> 6;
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
