/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.InPlaceMergeSorter;
import org.elasticsearch.common.io.stream.BytesRefStreamOutput;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Arrays;

/**
 * Builds the {@code flattened} value of one row of a dataset column. Every format reader that
 * produces a {@code flattened} column goes through this class, so two formats holding the same
 * pairs always produce the same bytes.
 * <p>
 * The value is:
 * <ol>
 *   <li>One JSON object per row, UTF-8, with no insignificant whitespace.</li>
 *   <li>Keys are full dotted names ({@code a.b}) at the top level of the object. Nested objects are
 *       never written; a caller walking a nested source object passes the dotted name itself.</li>
 *   <li>Keys are written sorted by their UTF-8 bytes (the {@link BytesRef} order), so two rows
 *       holding the same pairs give the same bytes whatever order they were added in. Grouping and
 *       equality compare these bytes.</li>
 *   <li>A key with one value writes it bare. A key with several writes a JSON array in the order
 *       they were added, keeping duplicates and nulls. A key's values are never sorted or
 *       de-duplicated.</li>
 *   <li>Values are written as given: a string as a JSON string, a long or a double as a JSON number,
 *       a boolean as {@code true}/{@code false}, a null as JSON {@code null}. A non-finite double has
 *       no JSON number form and is written the way the JSON layer writes it, as a string.</li>
 *   <li>Adding a key again appends to its values. {@link #clearValues} drops the values added so far
 *       for a key, so a reader whose format says the last value of a repeated key wins calls it
 *       before adding that value.</li>
 * </ol>
 * A row starts empty when the writer is created and after every {@link #finishRow}. A row with no
 * values appends a null position. The writer is not thread-safe; it keeps its scratch space between
 * rows so a scan does not allocate per pair.
 */
public final class FlattenedValueWriter {

    private static final byte STRING = 0;
    private static final byte LONG = 1;
    private static final byte DOUBLE = 2;
    private static final byte BOOLEAN = 3;
    private static final byte NULL = 4;
    /** Not a value: marks that the values added before it for the same key are dropped. */
    private static final byte CLEAR = 5;

    private static final class Entry {
        final BytesRefBuilder key = new BytesRefBuilder();
        final BytesRefBuilder string = new BytesRefBuilder();
        byte kind;
        long bits;
    }

    private Entry[] entries = new Entry[8];
    private int size;
    private final BytesRefStreamOutput out = new BytesRefStreamOutput();
    // Stable, so the values of one key stay in the order they were added; sorts in place.
    private final InPlaceMergeSorter sorter = new InPlaceMergeSorter() {
        @Override
        protected int compare(int i, int j) {
            return entries[i].key.get().compareTo(entries[j].key.get());
        }

        @Override
        protected void swap(int i, int j) {
            Entry tmp = entries[i];
            entries[i] = entries[j];
            entries[j] = tmp;
        }
    };

    /**
     * Adds a string value under the full dotted {@code key}. Keys and values are copied, so the
     * caller may reuse its buffers; the {@code String} overloads of every method behave the same.
     */
    public void addString(BytesRef key, BytesRef value) {
        next(key, STRING).string.copyBytes(value);
    }

    public void addString(String key, String value) {
        next(key, STRING).string.copyChars(value);
    }

    public void addLong(BytesRef key, long value) {
        next(key, LONG).bits = value;
    }

    public void addLong(String key, long value) {
        next(key, LONG).bits = value;
    }

    public void addDouble(BytesRef key, double value) {
        next(key, DOUBLE).bits = Double.doubleToRawLongBits(value);
    }

    public void addDouble(String key, double value) {
        next(key, DOUBLE).bits = Double.doubleToRawLongBits(value);
    }

    public void addBoolean(BytesRef key, boolean value) {
        next(key, BOOLEAN).bits = value ? 1 : 0;
    }

    public void addBoolean(String key, boolean value) {
        next(key, BOOLEAN).bits = value ? 1 : 0;
    }

    public void addNull(BytesRef key) {
        next(key, NULL);
    }

    public void addNull(String key) {
        next(key, NULL);
    }

    /**
     * Drops every value added so far in this row under {@code key}; values added after this call
     * are kept. Calling this before each add gives "last value wins" for a repeated key. A key left
     * with no values is not written.
     */
    public void clearValues(BytesRef key) {
        next(key, CLEAR);
    }

    public void clearValues(String key) {
        next(key, CLEAR);
    }

    /**
     * Drops the pairs added to the current row without appending anything, for a reader that
     * abandons a row part way through.
     */
    public void discardRow() {
        size = 0;
    }

    /**
     * Appends the current row's value to {@code builder}, or a null if the row holds no values,
     * and starts a new empty row.
     */
    public void finishRow(BytesRefBlock.Builder builder) {
        try {
            if (writeRow()) {
                builder.appendBytesRef(out.get());
            } else {
                builder.appendNull();
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } finally {
            size = 0;
        }
    }

    private boolean writeRow() throws IOException {
        if (size == 0) {
            return false;
        }
        sorter.sort(0, size);
        out.reset();
        boolean wroteAny = false;
        try (XContentBuilder json = new XContentBuilder(JsonXContent.jsonXContent, out)) {
            json.startObject();
            int start = 0;
            while (start < size) {
                BytesRef key = entries[start].key.get();
                int end = start + 1;
                while (end < size && entries[end].key.get().bytesEquals(key)) {
                    end++;
                }
                int from = start;
                for (int i = start; i < end; i++) {
                    if (entries[i].kind == CLEAR) {
                        from = i + 1;
                    }
                }
                int count = end - from;
                if (count > 0) {
                    wroteAny = true;
                    json.field(key.utf8ToString());
                    if (count == 1) {
                        writeValue(json, entries[from]);
                    } else {
                        json.startArray();
                        for (int i = from; i < end; i++) {
                            writeValue(json, entries[i]);
                        }
                        json.endArray();
                    }
                }
                start = end;
            }
            json.endObject();
        }
        return wroteAny;
    }

    private static void writeValue(XContentBuilder json, Entry entry) throws IOException {
        switch (entry.kind) {
            case STRING -> {
                BytesRef s = entry.string.get();
                json.utf8Value(s.bytes, s.offset, s.length);
            }
            case LONG -> json.value(entry.bits);
            case DOUBLE -> json.value(Double.longBitsToDouble(entry.bits));
            case BOOLEAN -> json.value(entry.bits != 0);
            case NULL -> json.nullValue();
            default -> throw new IllegalStateException("unexpected value kind [" + entry.kind + "]");
        }
    }

    private Entry next(BytesRef key, byte kind) {
        Entry entry = nextEntry(kind);
        entry.key.copyBytes(key);
        return entry;
    }

    private Entry next(String key, byte kind) {
        Entry entry = nextEntry(kind);
        entry.key.copyChars(key);
        return entry;
    }

    private Entry nextEntry(byte kind) {
        if (size == entries.length) {
            entries = Arrays.copyOf(entries, size * 2);
        }
        Entry entry = entries[size];
        if (entry == null) {
            entry = new Entry();
            entries[size] = entry;
        }
        size++;
        entry.kind = kind;
        return entry;
    }
}
