/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.escf;

import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.sourcebatch.ArrayReader;
import org.elasticsearch.sourcebatch.SourceValueType;
import org.elasticsearch.xcontent.Text;
import org.elasticsearch.xcontent.XContentString;

import java.util.Arrays;

/** Adapts {@link EscfColumn} data into typed cursors for use by field mappers. */
public final class EscfColumnTransforms {

    private static final BytesRef BOOLEAN_TRUE = new BytesRef("true");
    private static final BytesRef BOOLEAN_FALSE = new BytesRef("false");

    private EscfColumnTransforms() {}

    /**
     * Maps a BOOL array's dense bitset to the 0/1 values used by boolean doc values. Only the elements in
     * the current window are converted, keeping the row boundaries without visiting each row or parsing tags.
     */
    public static EscfColumnData booleanArrayToLongs(EscfColumn source, Recycler<BytesRef> recycler) {
        EscfArrayColumn array = (EscfArrayColumn) source;
        EscfColumn child = array.child();
        assert child.kind() == EscfColumnKind.BOOL;
        int[] offsets = EscfColumn.rebasedOffsets(array.rowOffsets(), array.docCount());
        int from = EscfColumn.intAt(array.rowOffsets(), 0);
        int count = offsets[array.docCount()];
        try (EscfColumnBuilder values = new EscfColumnBuilder(EscfColumnBuilder.CollisionPolicy.MERGE, recycler)) {
            values.lockScalar(EscfColumnKind.LONG);
            for (int e = from; e < from + count; e++) {
                values.addLong(child.getBooleanValue(e) ? 1L : 0L);
            }
            return EscfColumnData.ofArray(array.docCount(), array.validity, offsets, values.finish(count));
        }
    }

    /**
     * Writes all present values from {@code source} with doc-id &lt; {@code beforeDoc} into
     * {@code dest} via a fresh cursor. No filtering is applied.
     *
     * @throws IllegalArgumentException if {@code beforeDoc} exceeds {@code source.docCount()}
     */
    public static void backfillUtf8Before(EscfColumnBuilder dest, EscfColumn source, int beforeDoc) {
        backfillUtf8Before(dest, source, beforeDoc, 0);
    }

    /**
     * Writes all present values from {@code source} with doc-id &lt; {@code beforeDoc} into
     * {@code dest}, then writes the first {@code elementsOfBeforeDoc} elements of {@code beforeDoc}
     * itself. Use the 4-arg form when the caller has already consumed part of a multi-valued row
     * from {@code source} and needs those earlier elements replayed into {@code dest}.
     *
     * @param elementsOfBeforeDoc number of elements of {@code beforeDoc} to replay (0 = none)
     * @throws IllegalArgumentException if {@code beforeDoc} exceeds {@code source.docCount()}
     */
    public static void backfillUtf8Before(EscfColumnBuilder dest, EscfColumn source, int beforeDoc, int elementsOfBeforeDoc) {
        if (beforeDoc > source.docCount()) {
            throw new IllegalArgumentException("beforeDoc (" + beforeDoc + ") exceeds source docCount (" + source.docCount() + ")");
        }
        // We could always reach down and copy offsets and data directly. We don't need to use cursors.
        final ObjectTupleCursor<BytesRef> replayCursor = utf8Cursor(source, false);
        // Copy all elements of docs strictly before beforeDoc. After the loop, the cursor is already
        // positioned at the first element of beforeDoc (the exit-condition call consumed it without writing).
        int d;
        while ((d = replayCursor.nextDoc()) < beforeDoc) {
            dest.setString(d, replayCursor.value());
        }
        // Replay elementsOfBeforeDoc elements of beforeDoc using the current cursor position — do NOT
        // call nextDoc() first; the while loop above already advanced to beforeDoc.
        for (int i = 0; i < elementsOfBeforeDoc; i++) {
            assert d == beforeDoc : "expected doc " + beforeDoc + " but got " + d;
            dest.setString(d, replayCursor.value());
            if (i + 1 < elementsOfBeforeDoc) {
                d = replayCursor.nextDoc();
            }
        }
    }

    /**
     * Returns {@code true} when every present row is JSON {@code null} or an empty object ({@code {}},
     * the zero-entry {@link EscfRowBuffer#emptyObject} {@code KEY_VALUE} row). Used by object-valued
     * mappers such as {@code flattened}: a leaf column at the field's own path can only contain these
     * two no-op shapes; anything else is unexpected.
     */
    public static boolean allNullOrEmptyObject(EscfColumn column) {
        if (column.kind() != EscfColumnKind.UNION) {
            // Non-union columns hold a single uniform type, never null or an empty object, so any
            // present row disqualifies. Check presence without visiting individual rows.
            if (column.validity == null) {
                return column.docCount == 0; // dense: all rows present
            }
            return column.validity.cardinality() == 0; // sparse: no present rows
        }
        // Union column: visit only present rows; each carries its own type byte.
        for (PresentDocIterator it = column.presentDocs();;) {
            int row = it.nextDoc();
            if (row == DocIdSetIterator.NO_MORE_DOCS) {
                break;
            }
            byte type = column.typeByteForPresent(row);
            if (type == SourceValueType.NULL) {
                continue;
            }
            // next() returning true means the object has at least one entry.
            if (type != SourceValueType.KEY_VALUE || column.getKeyValue(row).next()) {
                return false;
            }
        }
        return true;
    }

    /**
     * Returns a cursor that stringifies every present value to its UTF-8 keyword form. Nested and
     * flat arrays are flattened to one tuple per leaf element (same doc-id repeated); absent rows
     * and empty arrays emit nothing. JSON null emits a tuple with {@code value()==null}.
     * Numbers render as {@code Long.toString} / {@code Double.toString}, except that a floating-point value that was
     * stored with its spelling yields that spelling, whether a dense DOUBLE column keeps it (see
     * {@link EscfColumnData#lexicalForms()}) or the value itself does ({@link SourceValueType#DOUBLE_TEXT}, which this
     * cursor reports as {@code DOUBLE}). BINARY and KEY_VALUE throw.
     *
     * @param column the source ESCF column
     * @param retainValues {@code false} when each value is consumed before the next {@link
     *                     ObjectTupleCursor#nextDoc()}, {@code true} when values are held past it (for
     *                     example buffered per-document before being encoded). Only affects the STRING
     *                     fast path: the stringifying branch below always produces fresh {@link BytesRef}s
     *                     over immutable bytes, so its values are retainable either way.
     * @return a forward-only cursor over stringified values
     */
    public static ObjectTupleCursor<BytesRef> utf8Cursor(EscfColumn column, boolean retainValues) {
        return typedUtf8Cursor(column, retainValues);
    }

    /** A {@link #utf8Cursor} that also reports each value's source type, to tell the string {@code "123"} from the number {@code 123}. */
    public abstract static class TypedUtf8Cursor extends ObjectTupleCursor<BytesRef> {
        /** The {@link SourceValueType} of the current value. */
        public abstract byte valueType();

        /** The current value, when {@link #valueType()} is {@code INT} or {@code LONG}. */
        public abstract long longValue();

        /** The current value, when {@link #valueType()} is {@code FLOAT} or {@code DOUBLE}. */
        public abstract double doubleValue();
    }

    /** Like {@link #utf8Cursor}, but also exposes {@link TypedUtf8Cursor#valueType()}. */
    public static TypedUtf8Cursor typedUtf8Cursor(EscfColumn column, boolean retainValues) {
        if (column.kind() == EscfColumnKind.STRING) {
            final ObjectTupleCursor<BytesRef> strings = column.bytesRefCursor(retainValues);
            return new TypedUtf8Cursor() {
                @Override
                public int nextDoc() {
                    return strings.nextDoc();
                }

                @Override
                public BytesRef value() {
                    return strings.value();
                }

                @Override
                public byte valueType() {
                    return SourceValueType.STRING;
                }

                @Override
                public long longValue() {
                    throw new IllegalStateException("value is a STRING, not a number");
                }

                @Override
                public double doubleValue() {
                    throw new IllegalStateException("value is a STRING, not a number");
                }
            };
        }
        return new StringifyingCursor(column);
    }

    private static final class StringifyingCursor extends TypedUtf8Cursor {

        private final EscfColumn column;
        private final PresentDocIterator present;
        private int currentDoc = -1;
        private BytesRef currentValue = null;
        // Stack of active array readers; grows on nested arrays, shrinks on exhaustion.
        private ArrayReader[] arStack = null;
        private int arDepth = 0;
        // The source type of the value last returned.
        private byte valueType = SourceValueType.NULL;
        // The number last returned, for longValue() and doubleValue().
        private long currentLong;
        private double currentDouble;

        StringifyingCursor(EscfColumn column) {
            this.column = column;
            this.present = column.presentDocs();
        }

        @Override
        public byte valueType() {
            return valueType;
        }

        @Override
        public long longValue() {
            assert valueType == SourceValueType.INT || valueType == SourceValueType.LONG : SourceValueType.name(valueType);
            return currentLong;
        }

        @Override
        public double doubleValue() {
            assert valueType == SourceValueType.FLOAT || valueType == SourceValueType.DOUBLE : SourceValueType.name(valueType);
            return currentDouble;
        }

        @Override
        public int nextDoc() {
            if (arDepth > 0 && advanceArray()) {
                return currentDoc;
            }
            int doc;
            while ((doc = present.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
                currentDoc = doc;
                byte t = column.typeByteForPresent(doc);
                valueType = t;
                switch (t) {
                    case SourceValueType.NULL -> {
                        currentValue = null;
                        return doc;
                    }
                    case SourceValueType.TRUE -> {
                        currentValue = BOOLEAN_TRUE;
                        return doc;
                    }
                    case SourceValueType.FALSE -> {
                        currentValue = BOOLEAN_FALSE;
                        return doc;
                    }
                    case SourceValueType.LONG -> {
                        currentLong = column.getLongValue(doc);
                        currentValue = new BytesRef(Long.toString(currentLong));
                        return doc;
                    }
                    case SourceValueType.DOUBLE, SourceValueType.DOUBLE_TEXT -> {
                        // A DOUBLE_TEXT row is a double that a union row stores with its spelling: report the double
                        valueType = SourceValueType.DOUBLE;
                        currentDouble = column.getDoubleValue(doc);
                        // A dense DOUBLE column renders the double, or returns its stored spelling when it has
                        // one; a union row returns the spelling of a DOUBLE_TEXT row.
                        currentValue = column.kind() == EscfColumnKind.DOUBLE || t == SourceValueType.DOUBLE_TEXT
                            ? utf8(column.getStringValue(doc))
                            : new BytesRef(Double.toString(currentDouble));
                        return doc;
                    }
                    case SourceValueType.STRING -> {
                        currentValue = column.getBinaryValue(doc);
                        return doc;
                    }
                    case SourceValueType.FIXED_ARRAY, SourceValueType.UNION_ARRAY -> {
                        pushArray(column.getArrayValue(doc));
                        if (advanceArray()) {
                            return doc;
                        }
                        // empty array: fall through to the next present doc
                    }
                    // Unsupported scalar type bytes. BINARY and KEY_VALUE are structurally
                    // incompatible with keyword conversion. INT and FLOAT are never written
                    // as scalar UNION type bytes by EscfColumnBuilder (only LONG/DOUBLE are);
                    // they only appear as element type bytes inside inline array payloads.
                    default -> throw new UnsupportedOperationException(
                        "utf8Cursor: unsupported ESCF value type [" + SourceValueType.name(t) + "] for string conversion"
                    );
                }
            }
            return DocIdSetIterator.NO_MORE_DOCS;
        }

        /** Returns true with {@link #currentValue} set at the next leaf; false when drained. */
        private boolean advanceArray() {
            while (arDepth > 0) {
                ArrayReader cur = arStack[arDepth - 1];
                if (cur.next() == false) {
                    arDepth--;
                    continue;
                }
                if (cur.isNull()) {
                    currentValue = null;
                    valueType = SourceValueType.NULL;
                    return true;
                }
                byte elemType = cur.type();
                valueType = elemType;
                switch (elemType) {
                    case SourceValueType.FIXED_ARRAY, SourceValueType.UNION_ARRAY -> pushArray(cur.nestedArray());
                    case SourceValueType.TRUE -> {
                        currentValue = BOOLEAN_TRUE;
                        return true;
                    }
                    case SourceValueType.FALSE -> {
                        currentValue = BOOLEAN_FALSE;
                        return true;
                    }
                    case SourceValueType.INT -> {
                        currentLong = cur.intValue();
                        currentValue = new BytesRef(Integer.toString(cur.intValue()));
                        return true;
                    }
                    case SourceValueType.LONG -> {
                        currentLong = cur.longValue();
                        currentValue = new BytesRef(Long.toString(currentLong));
                        return true;
                    }
                    case SourceValueType.FLOAT -> {
                        currentDouble = cur.floatValue();
                        currentValue = new BytesRef(Float.toString(cur.floatValue()));
                        return true;
                    }
                    case SourceValueType.DOUBLE, SourceValueType.DOUBLE_TEXT -> {
                        // A DOUBLE_TEXT element is a double stored with its spelling: report the double
                        valueType = SourceValueType.DOUBLE;
                        currentDouble = cur.doubleValue();
                        // The element's stored spelling when it has one (a columnar array's DOUBLE child, or a DOUBLE_TEXT
                        // element), else its canonical rendering.
                        currentValue = utf8(cur.textValue());
                        return true;
                    }
                    case SourceValueType.STRING -> {
                        XContentString.UTF8Bytes text = cur.textValue().bytes();
                        currentValue = new BytesRef(text.bytes(), text.offset(), text.length());
                        return true;
                    }
                    default -> throw new UnsupportedOperationException(
                        "utf8Cursor: unsupported ESCF array element type [" + SourceValueType.name(elemType) + "] for string conversion"
                    );
                }
            }
            return false;
        }

        private void pushArray(ArrayReader reader) {
            if (arStack == null) {
                arStack = new ArrayReader[4];
            } else if (arDepth == arStack.length) {
                arStack = Arrays.copyOf(arStack, arStack.length * 2);
            }
            arStack[arDepth++] = reader;
        }

        @Override
        public BytesRef value() {
            return currentValue;
        }
    }

    private static BytesRef utf8(Text text) {
        XContentString.UTF8Bytes bytes = text.bytes();
        return new BytesRef(bytes.bytes(), bytes.offset(), bytes.length());
    }
}
