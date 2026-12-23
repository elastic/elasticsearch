/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.DataInput;
import org.apache.lucene.store.DataOutput;
import org.elasticsearch.columnar.ColumnMetadata;
import org.elasticsearch.columnar.FormatVersion;
import org.elasticsearch.columnar.numeric.NumericColumnMetadata;
import org.elasticsearch.columnar.substrate.ColumnIteratorMetadata;
import org.elasticsearch.columnar.substrate.DiskSpans;
import org.elasticsearch.columnar.substrate.MonotonicWriter;

import java.io.IOException;
import java.util.Arrays;
import java.util.Objects;

/**
 * Describes a string column — single- or multi-valued. Slots are addressed by value address in the order
 * they were written (never reordered). What places a value in the column's bytes is kept per block rather than
 * per value, so it is a fraction of the column's size.
 *
 * <p>A column takes one of two layouts, and each says only what its own layout has. {@link Plain} reads its
 * values straight out of {@link Plain#values()}. {@link Dictionary} instead reads an ordinal from
 * {@link Dictionary#ordinals()} and resolves it against {@link Dictionary#dictionary()}; it stores no values
 * of its own, since a value is either named by a term or held in {@link Dictionary#escapes()}.
 *
 * <p>What both layouts have is here: how many documents and values the column holds, how many of those slots
 * are null, what the values would occupy stored plainly, where each document's slots begin
 * ({@link #addressing()}), whether the values arrive in order, and what the column recorded of the terms
 * it holds most.
 *
 * <p>Where the nulls are is not shared, because the two layouts can afford different answers. {@link Plain}
 * stores a null as a code of its own in its lengths, below every length. {@link Dictionary}
 * names a null with a reserved ordinal, which costs no table and keeps a null out of every term's ordinal
 * range — so a query answered from the ordinals alone is not also answering for the empty term.
 *
 * <p>From {@link FormatVersion#VERSION_NO_NULL_SLOTS} a column holds no null slot and records no null count.
 * The null code and the null ordinal stay reserved, so every version decodes the same codes, but are never written.
 */
public sealed interface StringColumnMetadata extends ColumnMetadata permits StringColumnMetadata.Plain, StringColumnMetadata.Dictionary {

    /** The documents that have a value, and where each one's values begin. */
    ColumnIteratorMetadata iterator();

    /** How many documents have a value. */
    int numDocsWithField();

    /** How many slots the column holds across all documents, null slots included. */
    long numValues();

    /**
     * How many of the column's slots are null. Recorded whichever layout follows, and for both the same
     * reason: a merge that would otherwise count its inputs reads this off each of them, and the layout is
     * not chosen until after the count is in. Which layout it is decides where the nulls themselves are
     * recorded, not whether the count is.
     */
    long numNullSlots();

    /** What the column's values would occupy stored plainly, which a decision about its layout is weighed against. */
    long valueBytes();

    /**
     * The shortest value in bytes, or {@code -1} when no slot holds one. Recorded so a merge knows its output's
     * lengths from its inputs without reading their values.
     */
    int minLength();

    /** The longest value in bytes, or {@code -1} when no slot holds one. */
    int maxLength();

    /**
     * How many slots each document holds and where every block of those counts begins, present only when
     * the slots and the documents are not in step. When every document holds exactly one slot it is dropped
     * and a document's value address is its rank.
     *
     * <p>Shared by both layouts, unlike the nulls: finding where a document's slots are is the same question
     * whichever layout names them. The counts are in the addressing and the bases in the navigation, both
     * read off-heap from the mapped input, and their small metadata is kept here.
     */
    SlotAddressing addressing();

    /**
     * Whether the column's values arrive in non-decreasing term order, as they do under an index sort on
     * this field. A term is then a contiguous run of ranks, which a search can find by bisecting the values
     * instead of comparing every one of them.
     */
    /** What the sorted flag is written as, so the two sides of the wire name it rather than spell 1 and 0. */
    byte SORTED = 1;
    byte NOT_SORTED = 0;

    boolean valuesSorted();

    /** What the column recorded of the terms it holds most, or null when it recorded nothing. */
    Summary summary();

    /** Which layout the column takes, as written on disk. */
    StringColumnLayout layout();

    /** The same column, with what it surveyed recorded beside it. */
    StringColumnMetadata withSummary(Summary summary);

    /** Writes what this layout has, after the fields both layouts share. */
    void writeBody(DataOutput out, FormatVersion formatVersion) throws IOException;

    /** Whether this column recorded what it surveyed. */
    default boolean hasSummary() {
        return summary() != null;
    }

    /**
     * True when a document holds more than one slot. The counts alone do not answer it — a document holding
     * none cancels out one holding two — so the addressing records it as the documents are written.
     */
    default boolean multiValued() {
        return addressing().someDocumentHoldsSeveral();
    }

    /**
     * Whether a document's value address has to be looked up rather than being its rank. That is any column
     * where the slots and the documents are not in step, which a document holding several slots causes and a
     * document holding none — an empty array — causes just as much. The two cancel out in the counts, so the
     * column records it rather than deriving it: the addressing is kept exactly where it is needed.
     */
    default boolean hasValueAddresses() {
        return SlotAddressing.NONE.equals(addressing()) == false;
    }

    /** True when at least one slot in the column is null. */
    default boolean hasNullSlots() {
        return numNullSlots() > 0;
    }

    /**
     * What a column records of the terms it holds most, so a merge can work out a vocabulary from its
     * inputs instead of reading their values again. The counts are the survey's, and so are lower bounds.
     *
     * <p>Where a dictionary column's summary selects exactly the terms its dictionary holds, the terms are
     * not written twice and only the counts are stored beside it. The two selections answer different
     * quotas, so a dictionary column may equally carry summary terms of its own.
     *
     * @param terms        the summarised terms in term order, or null when they are the dictionary
     * @param countsOffset where the counts, one vlong per term, begin
     * @param countsLength how many bytes they occupy
     * @param numValues    the values a dictionary would have to name, which the counts are a share of, so
     *                     null slots are not among them: a null is named by an ordinal of its own
     */
    record Summary(ValueStream.Metadata terms, long countsOffset, long countsLength, long numValues, BestCoverage bestCoverage) {

        boolean hasTerms() {
            return countsLength > 0;
        }
    }

    /**
     * A column that stores its values as they were written.
     *
     * <p>A null occupies an address like any other slot and stores no bytes; its length, which the column keeps
     * for every slot, is what tells it from an empty string.
     *
     * @param values       the values and their lengths; null for a column with no document holding one
     * @param valuesWorthNaming whether a page of this column is worth naming its values with ordinals rather
     *                          than handing the bytes over. The survey that turned the dictionary down answers
     *                          it: values that did not cover enough of the column to earn one do not repeat
     *                          enough for a page to earn one either. A column written under no dictionary
     *                          policy was never surveyed, and leaves the page to decide as it always has
     * @param skippers     where the skip regions are in the skip-index file, at most one of each kind: the separators of a
     *                     column in term order, or the Bloom filters and the bounds of its chunks; empty for a column that
     *                     records none
     */
    record Plain(
        ColumnIteratorMetadata iterator,
        int numDocsWithField,
        long numValues,
        long numNullSlots,
        long valueBytes,
        int minLength,
        int maxLength,
        SlotAddressing addressing,
        PlainValues.Metadata values,
        boolean valuesSorted,
        boolean valuesWorthNaming,
        Skipper[] skippers,
        Summary summary
    ) implements StringColumnMetadata {

        /** Most regions a column holds: headroom over the three plain kinds, so a count above it is corrupt. */
        static final int MAX_SKIPPERS = 4;

        static final Skipper[] NO_SKIPPERS = new Skipper[0];

        /**
         * Where the skip-index region of a column is: {@code kind} is the id of the {@link PlainSkipKind} that wrote it and
         * so reads it, followed in the skip-index file by {@code entryCount} directory entries, then {@code payloadLength}
         * bytes.
         */
        record Skipper(byte kind, long dataOffset, int entryCount, long payloadLength) {

            static final byte NONE = 0;

            /** The first layout version whose metadata can hold this skipper. */
            FormatVersion since() {
                return kind == ChunkRangeSkip.ID ? FormatVersion.VERSION_PLAIN_CHUNK_RANGES : FormatVersion.VERSION_SKIP_INDEX_PLAIN;
            }

            /** The bytes the region takes in the skip-index file. */
            long regionLength() {
                return PlainSkipKind.forId(kind).regionLength(entryCount, payloadLength);
            }

            void writeTo(DataOutput out) throws IOException {
                out.writeByte(kind);
                out.writeVLong(dataOffset);
                out.writeVInt(entryCount);
                out.writeVLong(payloadLength);
            }

            static Skipper readOptionally(DataInput in, long numValues, FormatVersion formatVersion) throws IOException {
                final byte kind = in.readByte();
                if (kind == NONE) {
                    return null;
                }
                final Skipper skipper = readRegion(kind, in, numValues);
                if (formatVersion.onOrAfter(skipper.since()) == false) {
                    throw new CorruptIndexException(
                        "format version [" + formatVersion.version() + "] cannot hold the plain skip kind [" + kind + "]",
                        in
                    );
                }
                return skipper;
            }

            static Skipper readFrom(DataInput in, long numValues) throws IOException {
                return readRegion(in.readByte(), in, numValues);
            }

            private static Skipper readRegion(byte kind, DataInput in, long numValues) throws IOException {
                try {
                    PlainSkipKind.forId(kind);
                } catch (IllegalArgumentException e) {
                    throw new CorruptIndexException(e.getMessage(), in, e);
                }
                final Skipper skipper = new Skipper(kind, in.readVLong(), in.readVInt(), in.readVLong());
                if (skipper.dataOffset < 0 || skipper.payloadLength < 0 || skipper.entryCount < 1 || skipper.entryCount > numValues) {
                    throw new CorruptIndexException("invalid plain skipper " + skipper + " for [" + numValues + "] values", in);
                }
                return skipper;
            }
        }

        /**
         * Reads the regions of a column. From {@link FormatVersion#VERSION_PLAIN_SKIP_LIST} they are a count followed by the
         * regions. {@link FormatVersion#VERSION_PLAIN_CHUNK_RANGES} has a slot for the region that serves terms and order and
         * one for the bounds of the chunks, and earlier versions have the first only.
         */
        static Skipper[] readSkippers(DataInput in, long numValues, FormatVersion formatVersion) throws IOException {
            if (formatVersion.onOrAfter(FormatVersion.VERSION_PLAIN_SKIP_LIST)) {
                final int count = in.readVInt();
                if (count < 0 || count > MAX_SKIPPERS) {
                    throw new CorruptIndexException("invalid number of plain skippers [" + count + "]", in);
                }
                final Skipper[] skippers = new Skipper[count];
                for (int i = 0; i < count; i++) {
                    final Skipper skipper = Skipper.readFrom(in, numValues);
                    if (skipper.kind() == BloomSkip.ESCAPES_ID) {
                        throw new CorruptIndexException("plain column has the dictionary only skip kind [" + skipper.kind() + "]", in);
                    }
                    for (int read = 0; read < i; read++) {
                        if (skippers[read].kind() == skipper.kind()) {
                            throw new CorruptIndexException("plain skip kind [" + skipper.kind() + "] recorded twice", in);
                        }
                    }
                    skippers[i] = skipper;
                }
                return skippers;
            }
            if (formatVersion.onOrAfter(FormatVersion.VERSION_SKIP_INDEX_PLAIN) == false) {
                return NO_SKIPPERS;
            }
            final Skipper skipper = Skipper.readOptionally(in, numValues, formatVersion);
            if (skipper != null && skipper.kind() == ChunkRangeSkip.ID) {
                throw new CorruptIndexException(
                    "the skip region that serves terms and order of a plain column has the skip kind [" + skipper.kind() + "]",
                    in
                );
            }
            if (formatVersion.onOrAfter(FormatVersion.VERSION_PLAIN_CHUNK_RANGES) == false) {
                return skipper == null ? NO_SKIPPERS : new Skipper[] { skipper };
            }
            final Skipper chunkRanges = Skipper.readOptionally(in, numValues, formatVersion);
            if (chunkRanges != null && chunkRanges.kind() != ChunkRangeSkip.ID) {
                throw new CorruptIndexException(
                    "the bounds of the chunks of a plain column have the skip kind [" + chunkRanges.kind() + "]",
                    in
                );
            }
            if (skipper == null) {
                return chunkRanges == null ? NO_SKIPPERS : new Skipper[] { chunkRanges };
            }
            return chunkRanges == null ? new Skipper[] { skipper } : new Skipper[] { skipper, chunkRanges };
        }

        private static boolean distinctKinds(Skipper[] skippers) {
            for (int i = 0; i < skippers.length; i++) {
                for (int j = 0; j < i; j++) {
                    if (skippers[j].kind() == skippers[i].kind()) {
                        return false;
                    }
                }
            }
            return true;
        }

        /** Takes the array over: the caller does not change it afterwards. */
        public Plain withSkippers(Skipper... skippers) {
            return new Plain(
                iterator,
                numDocsWithField,
                numValues,
                numNullSlots,
                valueBytes,
                minLength,
                maxLength,
                addressing,
                values,
                valuesSorted,
                valuesWorthNaming,
                skippers,
                summary
            );
        }

        /** The region that serves terms and order: the first that is not the bounds of the chunks, or null. */
        public Skipper skipper() {
            for (Skipper skipper : skippers) {
                if (skipper.kind() != ChunkRangeSkip.ID) {
                    return skipper;
                }
            }
            return null;
        }

        /** The region that bounds the chunks, which serves range and prefix queries, or null. */
        public Skipper chunkRanges() {
            for (Skipper skipper : skippers) {
                if (skipper.kind() == ChunkRangeSkip.ID) {
                    return skipper;
                }
            }
            return null;
        }

        @Override
        public StringColumnLayout layout() {
            return StringColumnLayout.PLAIN;
        }

        // A record compares an array component by identity, so these compare the skippers by content.
        @Override
        public boolean equals(Object o) {
            return o instanceof Plain other
                && numDocsWithField == other.numDocsWithField
                && numValues == other.numValues
                && numNullSlots == other.numNullSlots
                && valueBytes == other.valueBytes
                && minLength == other.minLength
                && maxLength == other.maxLength
                && valuesSorted == other.valuesSorted
                && valuesWorthNaming == other.valuesWorthNaming
                && Objects.equals(iterator, other.iterator)
                && Objects.equals(addressing, other.addressing)
                && Objects.equals(values, other.values)
                && Arrays.equals(skippers, other.skippers)
                && Objects.equals(summary, other.summary);
        }

        @Override
        public int hashCode() {
            return Objects.hash(
                iterator,
                numDocsWithField,
                numValues,
                numNullSlots,
                valueBytes,
                minLength,
                maxLength,
                addressing,
                values,
                valuesSorted,
                valuesWorthNaming,
                Arrays.hashCode(skippers),
                summary
            );
        }

        @Override
        public String toString() {
            return "Plain[numDocsWithField="
                + numDocsWithField
                + ", numValues="
                + numValues
                + ", valueBytes="
                + valueBytes
                + ", skippers="
                + Arrays.toString(skippers)
                + "]";
        }

        @Override
        public Plain withSummary(Summary summary) {
            return new Plain(
                iterator,
                numDocsWithField,
                numValues,
                numNullSlots,
                valueBytes,
                minLength,
                maxLength,
                addressing,
                values,
                valuesSorted,
                valuesWorthNaming,
                skippers,
                summary
            );
        }

        @Override
        public void writeBody(DataOutput out, FormatVersion formatVersion) throws IOException {
            values.writeTo(out, formatVersion);
            out.writeByte((byte) (valuesWorthNaming ? 1 : 0));
            if (formatVersion.onOrAfter(FormatVersion.VERSION_PLAIN_SKIP_LIST)) {
                if (skippers.length > MAX_SKIPPERS) {
                    throw new IllegalStateException("too many plain skippers [" + skippers.length + "]");
                }
                if (distinctKinds(skippers) == false) {
                    throw new IllegalStateException("a plain skip kind is recorded twice");
                }
                out.writeVInt(skippers.length);
                for (Skipper skipper : skippers) {
                    skipper.writeTo(out);
                }
            } else if (formatVersion.onOrAfter(FormatVersion.VERSION_PLAIN_CHUNK_RANGES)) {
                final Skipper terms = skipper();
                final Skipper bounds = chunkRanges();
                if (skippers.length > (terms == null ? 0 : 1) + (bounds == null ? 0 : 1)) {
                    throw new IllegalStateException(
                        "format version ["
                            + formatVersion.version()
                            + "] holds one region that serves terms and one that bounds the chunks, got ["
                            + skippers.length
                            + "]"
                    );
                }
                writeSlot(out, terms);
                writeSlot(out, bounds);
            } else if (formatVersion.onOrAfter(FormatVersion.VERSION_SKIP_INDEX_PLAIN)) {
                if (skippers.length > 1) {
                    throw new IllegalStateException(
                        "format version [" + formatVersion.version() + "] holds one plain skipper, got [" + skippers.length + "]"
                    );
                }
                if (skippers.length == 0) {
                    out.writeByte(Skipper.NONE);
                } else if (formatVersion.onOrAfter(skippers[0].since())) {
                    skippers[0].writeTo(out);
                } else {
                    throw new IllegalStateException(
                        "format version [" + formatVersion.version() + "] cannot hold the plain skip kind [" + skippers[0].kind() + "]"
                    );
                }
            } else if (skippers.length > 0) {
                throw new IllegalStateException("format version [" + formatVersion.version() + "] has no room for a plain skipper");
            }
        }

        private static void writeSlot(DataOutput out, Skipper skipper) throws IOException {
            if (skipper == null) {
                out.writeByte(Skipper.NONE);
            } else {
                skipper.writeTo(out);
            }
        }
    }

    /**
     * A column that names its values with ordinals into {@link #dictionary()}. A value the dictionary does
     * not hold escapes into {@link #escapes()}, found by counting the escapes before it, which
     * {@link #escapeRanks()} makes bounded work by recording how many came before every
     * {@link #escapeRankBlockSize()} values.
     *
     * <p>Two ordinals are reserved. {@link #NULL_ORDINAL} names a null, so the {@link #dictionarySize()} terms
     * take the ordinals from {@link #FIRST_TERM_ORDINAL} up, and {@link #escapeOrdinal()} — the first ordinal
     * past them — marks a value the dictionary does not hold. Naming a null rather than tabling it keeps this
     * layout's hot path free of the
     * question: a null is in no term's ordinal range, so a query resolved against the dictionary excludes
     * nulls without a second lookup and can never confuse one with the empty term. It also keeps nulls out of
     * the escapes, which a column-wide {@code escapeCount == 0} is worth staying on the right side of.
     *
     * <p>Zero rather than another value above the terms, so recognising a null takes no knowledge of how
     * large the dictionary is and adding a term never moves it.
     */
    record Dictionary(
        ColumnIteratorMetadata iterator,
        int numDocsWithField,
        long numValues,
        long numNullSlots,
        long valueBytes,
        int minLength,
        int maxLength,
        SlotAddressing addressing,
        ValueStream.Metadata dictionary,
        NumericColumnMetadata ordinals,
        ValueStream.Metadata escapes,
        MonotonicWriter.Table escapeRanks,
        int escapeRankBlockSize,
        int dictionarySize,
        boolean valuesSorted,
        Plain.Skipper escapeFilters,
        Summary summary
    ) implements StringColumnMetadata {

        @Override
        public StringColumnLayout layout() {
            return StringColumnLayout.DICTIONARY;
        }

        /** The ordinal naming a null slot. Fixed, so it costs a reader nothing to know. */
        public static final int NULL_ORDINAL = 0;

        /** The ordinal of the first term, the reserved null taking the one below it. */
        public static final int FIRST_TERM_ORDINAL = NULL_ORDINAL + 1;

        /** Whether any value escaped the dictionary. */
        public boolean hasEscapes() {
            return escapes != null && escapes.numValues() > 0;
        }

        /** The ordinal marking a value no term names, one past the last term. */
        public int escapeOrdinal() {
            return dictionarySize + FIRST_TERM_ORDINAL;
        }

        @Override
        public Dictionary withSummary(Summary summary) {
            return new Dictionary(
                iterator,
                numDocsWithField,
                numValues,
                numNullSlots,
                valueBytes,
                minLength,
                maxLength,
                addressing,
                dictionary,
                ordinals,
                escapes,
                escapeRanks,
                escapeRankBlockSize,
                dictionarySize,
                valuesSorted,
                escapeFilters,
                summary
            );
        }

        /** This column with the Bloom filters of its escaped values, which are at {@code escapeFilters}. */
        Dictionary withEscapeFilters(Plain.Skipper escapeFilters) {
            return new Dictionary(
                iterator,
                numDocsWithField,
                numValues,
                numNullSlots,
                valueBytes,
                minLength,
                maxLength,
                addressing,
                dictionary,
                ordinals,
                escapes,
                escapeRanks,
                escapeRankBlockSize,
                dictionarySize,
                valuesSorted,
                escapeFilters,
                summary
            );
        }

        @Override
        public void writeBody(DataOutput out, FormatVersion formatVersion) throws IOException {
            out.writeVInt(dictionarySize);
            dictionary.writeTo(out, formatVersion);
            ordinals.writeTo(out, formatVersion);
            escapes.writeTo(out, formatVersion);
            if (escapes.numValues() > 0) {
                out.writeVInt(escapeRankBlockSize);
                writeTable(out, escapeRanks);
                if (formatVersion.onOrAfter(FormatVersion.VERSION_MEMBERSHIP_FILTER)) {
                    out.writeByte((byte) (escapeFilters == null ? 0 : 1));
                    if (escapeFilters != null) {
                        escapeFilters.writeTo(out);
                    }
                } else if (escapeFilters != null) {
                    throw new IllegalStateException("format version [" + formatVersion.version() + "] has no room for escape filters");
                }
            }
        }
    }

    static StringColumnMetadata empty(ColumnIteratorMetadata iterator) {
        return plain(iterator, 0, 0, 0, 0, -1, -1, SlotAddressing.NONE, null, true, false);
    }

    /** A column that stores its values as they were written. */
    static Plain plain(
        ColumnIteratorMetadata iterator,
        int numDocsWithField,
        long numValues,
        long numNullSlots,
        long valueBytes,
        int minLength,
        int maxLength,
        SlotAddressing addressing,
        PlainValues.Metadata values,
        boolean valuesSorted,
        boolean valuesWorthNaming
    ) {
        return new Plain(
            iterator,
            numDocsWithField,
            numValues,
            numNullSlots,
            valueBytes,
            minLength,
            maxLength,
            addressing,
            values,
            valuesSorted,
            valuesWorthNaming,
            Plain.NO_SKIPPERS,
            null
        );
    }

    /** A column that names its values with ordinals into {@code dictionary}. */
    static Dictionary dictionary(
        ColumnIteratorMetadata iterator,
        int numDocsWithField,
        long numValues,
        long numNullSlots,
        long valueBytes,
        int minLength,
        int maxLength,
        SlotAddressing addressing,
        ValueStream.Metadata dictionary,
        NumericColumnMetadata ordinals,
        ValueStream.Metadata escapes,
        MonotonicWriter.Table escapeRanks,
        int escapeRankBlockSize,
        int dictionarySize,
        boolean valuesSorted
    ) {
        return new Dictionary(
            iterator,
            numDocsWithField,
            numValues,
            numNullSlots,
            valueBytes,
            minLength,
            maxLength,
            addressing,
            dictionary,
            ordinals,
            escapes,
            escapeRanks,
            escapeRankBlockSize,
            dictionarySize,
            valuesSorted,
            null,
            null
        );
    }

    @Override
    default void addSpans(DiskSpans spans) {
        iterator().addSpans(spans);
        if (numDocsWithField() == 0) {
            return;
        }
        if (hasValueAddresses()) {
            addressing().addSpans(spans);
        }
        if (summary() != null) {
            if (summary().terms() != null) {
                summary().terms().addSpans(spans);
            }
            spans.add(DiskSpans.File.DATA, summary().countsOffset(), summary().countsLength());
        }
        switch (this) {
            case Plain plain -> {
                plain.values().addSpans(spans);
                for (Plain.Skipper skipper : plain.skippers()) {
                    spans.add(DiskSpans.File.SKIP, skipper.dataOffset(), skipper.regionLength());
                }
            }
            case Dictionary dictionary -> {
                dictionary.dictionary().addSpans(spans);
                dictionary.ordinals().addSpans(spans);
                if (dictionary.escapes() != null) {
                    dictionary.escapes().addSpans(spans);
                }
                if (dictionary.escapeFilters() != null) {
                    spans.add(DiskSpans.File.SKIP, dictionary.escapeFilters().dataOffset(), dictionary.escapeFilters().regionLength());
                }
                spans.add(DiskSpans.File.NAVIGATION, dictionary.escapeRanks());
            }
        }
    }

    @Override
    default void writeTo(DataOutput out, FormatVersion formatVersion) throws IOException {
        iterator().writeTo(out);
        out.writeVInt(numDocsWithField());
        if (numDocsWithField() == 0) {
            return;
        }
        out.writeVLong(numValues());
        if (formatVersion.onOrAfter(FormatVersion.VERSION_NO_NULL_SLOTS) == false) {
            out.writeVLong(numNullSlots());
        } else if (numNullSlots() != 0) {
            throw new IllegalStateException(
                "format version [" + formatVersion.version() + "] has no room for null slots, but the column holds " + numNullSlots()
            );
        }
        out.writeVLong(valueBytes());
        // Shifted by one, since a column holding only nulls has no length at all.
        out.writeVInt(minLength() + 1);
        out.writeVInt(maxLength() + 1);
        out.writeByte(valuesSorted() ? SORTED : NOT_SORTED);
        // Written ahead of the layout because finding a document's slots is the same question whichever
        // layout follows, and gated on counts already on the wire above. How the nulls among those slots are
        // recorded is not shared, so that goes in the body.
        out.writeByte((byte) (hasValueAddresses() ? 1 : 0));
        if (hasValueAddresses()) {
            addressing().writeTo(out, formatVersion);
        }
        out.writeByte(layout().id());
        writeBody(out, formatVersion);
        final Summary summary = summary();
        out.writeByte((byte) (summary == null ? 0 : 1));
        if (summary != null) {
            // A dictionary column's summary terms are its dictionary, so only the counts are written.
            out.writeByte((byte) (summary.terms() == null ? 0 : 1));
            if (summary.terms() != null) {
                summary.terms().writeTo(out, formatVersion);
            }
            out.writeVLong(summary.countsOffset());
            out.writeVLong(summary.countsLength());
            out.writeVLong(summary.numValues());
            out.writeVLong(summary.bestCoverage().cap());
            out.writeVLong(summary.bestCoverage().namedValues());
        }
    }

    /**
     * Reads metadata written by {@link #writeTo}.
     *
     * <p>{@code formatVersion} is the on-disk version returned by
     * {@link org.elasticsearch.columnar.substrate.ColumnarCodecUtil#checkHeader}. Fields added in a later
     * layout version are gated on it:
     * <pre>{@code
     * if (formatVersion.onOrAfter(FormatVersion.VERSION_PLAIN_SKIP_LIST)) {
     *     skippers = Plain.readSkippers(in, numValues, formatVersion);
     * }
     * }</pre>
     */
    static StringColumnMetadata readFrom(DataInput in, int maxDoc, final FormatVersion formatVersion) throws IOException {
        ColumnIteratorMetadata iterator = ColumnIteratorMetadata.readFrom(in, maxDoc, formatVersion);
        int numDocsWithField = in.readVInt();
        if (numDocsWithField == 0) {
            return empty(iterator);
        }
        long numValues = in.readVLong();
        long numNullSlots = formatVersion.onOrAfter(FormatVersion.VERSION_NO_NULL_SLOTS) ? 0 : in.readVLong();
        long valueBytes = in.readVLong();
        int minLength = in.readVInt() - 1;
        int maxLength = in.readVInt() - 1;
        boolean valuesSorted = in.readByte() == SORTED;
        SlotAddressing addressing = in.readByte() != 0 ? SlotAddressing.readFrom(in, formatVersion) : SlotAddressing.NONE;
        StringColumnLayout layout = StringColumnLayout.fromId(in.readByte());
        final StringColumnMetadata column = switch (layout) {
            case PLAIN -> {
                final PlainValues.Metadata values = PlainValues.Metadata.readFrom(in, formatVersion);
                final boolean valuesWorthNaming = in.readByte() != 0;
                final Plain.Skipper[] skippers = Plain.readSkippers(in, values.numValues(), formatVersion);
                yield plain(
                    iterator,
                    numDocsWithField,
                    numValues,
                    numNullSlots,
                    valueBytes,
                    minLength,
                    maxLength,
                    addressing,
                    values,
                    valuesSorted,
                    valuesWorthNaming
                ).withSkippers(skippers);
            }
            case DICTIONARY -> {
                final int dictionarySize = in.readVInt();
                final ValueStream.Metadata dictionary = ValueStream.Metadata.readFrom(in, formatVersion);
                final NumericColumnMetadata ordinals = NumericColumnMetadata.readFrom(in, maxDoc, formatVersion);
                final ValueStream.Metadata escapes = ValueStream.Metadata.readFrom(in, formatVersion);
                final int escapeRankBlockSize = escapes.numValues() > 0 ? in.readVInt() : 0;
                final MonotonicWriter.Table escapeRanks = escapes.numValues() > 0 ? readTable(in) : MonotonicWriter.Table.NONE;
                final Plain.Skipper escapeFilters = escapes.numValues() > 0
                    && formatVersion.onOrAfter(FormatVersion.VERSION_MEMBERSHIP_FILTER)
                    && in.readByte() != 0 ? Plain.Skipper.readFrom(in, escapes.numValues()) : null;
                yield dictionary(
                    iterator,
                    numDocsWithField,
                    numValues,
                    numNullSlots,
                    valueBytes,
                    minLength,
                    maxLength,
                    addressing,
                    dictionary,
                    ordinals,
                    escapes,
                    escapeRanks,
                    escapeRankBlockSize,
                    dictionarySize,
                    valuesSorted
                ).withEscapeFilters(escapeFilters);
            }
        };
        if (in.readByte() == 0) {
            return column;
        }
        final ValueStream.Metadata summaryTerms = in.readByte() == 0 ? null : ValueStream.Metadata.readFrom(in, formatVersion);
        final long countsOffset = in.readVLong();
        final long countsLength = in.readVLong();
        final long summaryValues = in.readVLong();
        final long bestCoverageCap = in.readVLong();
        final long bestCoverageValues = in.readVLong();
        return column.withSummary(
            new Summary(
                summaryTerms,
                countsOffset,
                countsLength,
                summaryValues,
                BestCoverage.of(bestCoverageValues, summaryValues, bestCoverageCap)
            )
        );
    }

    private static void writeTable(DataOutput out, MonotonicWriter.Table table) throws IOException {
        out.writeVLong(table.dataOffset());
        out.writeVLong(table.dataLength());
        out.writeVInt(table.meta().length);
        out.writeBytes(table.meta(), 0, table.meta().length);
    }

    private static MonotonicWriter.Table readTable(DataInput in) throws IOException {
        final long dataOffset = in.readVLong();
        final long dataLength = in.readVLong();
        final byte[] meta = new byte[in.readVInt()];
        in.readBytes(meta, 0, meta.length);
        return new MonotonicWriter.Table(dataOffset, dataLength, meta);
    }
}
