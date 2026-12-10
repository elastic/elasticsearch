/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar.string;

import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.TwoPhaseIterator;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.columnar.membership.Hash64;
import org.elasticsearch.columnar.membership.MembershipProbe;
import org.elasticsearch.columnar.substrate.BytesSink;
import org.elasticsearch.columnar.substrate.ColumnInputs;
import org.elasticsearch.columnar.substrate.ColumnIterator;

import java.io.IOException;
import java.util.NavigableSet;
import java.util.Set;
import java.util.function.Predicate;

/**
 * A column that stores its values. Nothing names a value but its own bytes, so every filter the column's
 * order cannot answer compares them, and a page hands them over as they are.
 *
 * <p>A null takes an address like any other slot and stores no bytes. Its stored length is what tells it
 * from an empty string, so every read and every filter that can meet one asks the lengths.
 */
public final class PlainStringColumnReader extends StringColumnReader {

    /** Whether the column's values repeat often enough that naming a page's values pays, as the writer found. */
    private final boolean valuesWorthNaming;

    private final PlainValues.Reader values;

    private final boolean hasNullSlots;

    /** The most terms of a set query that are put to the filters of the chunks, whatever the column holds. */
    static final int ANY_OF_FILTER_MAX_TERMS = 256;

    private final StringColumnMetadata.Plain.Skipper skipper;

    private final IndexInput skipIndex;

    private final long numValues;

    PlainStringColumnReader(StringColumnMetadata.Plain column, ColumnInputs inputs, IndexInput skipIndex) throws IOException {
        super(column, inputs, column.values() == null ? StringColumnOptions.DEFAULT_VALUES_PER_BLOCK : column.values().valuesPerBlock());
        this.valuesWorthNaming = column.valuesWorthNaming();
        this.values = column.numDocsWithField() == 0 ? null : column.values().open(inputs);
        this.hasNullSlots = column.hasNullSlots();
        this.skipper = column.skipper();
        this.skipIndex = skipIndex;
        this.numValues = column.values() == null ? 0 : column.values().numValues();
    }

    /**
     * The ranks the ends of a match can lie in, from the chunks the region does not rule out. The chunks it keeps are
     * one run, the first holds the lower end or sits just before it, and the last holds the upper end.
     */
    @Override
    protected SortedWindows sortedWindows(PlainSkipQuery query) throws IOException {
        if (skipper == null) {
            return super.sortedWindows(query);
        }
        final PlainSkipKind.Reader bounds = PlainSkipKind.forId(skipper.kind()).newReader(skipper, numValues, skipIndex);
        final int first = bounds.nextCandidate(0, query);
        if (first >= bounds.entryCount()) {
            return SortedWindows.NONE;
        }
        final int last = bounds.candidatesEnd(first, query) - 1;
        return new SortedWindows(
            Math.toIntExact(bounds.firstSlot(first)),
            Math.toIntExact(bounds.endSlot(first)),
            Math.toIntExact(bounds.firstSlot(last)),
            Math.toIntExact(bounds.endSlot(last))
        );
    }

    /**
     * Whether a query for {@code termCount} terms is put to the filters. A probe reads a bucket a term in each entry, and
     * the more terms there are the likelier an entry holds one. Terms that are all held keep about {@code 1 - (1 - 1/e)^n}
     * of {@code e} entries, so the filters pay while the terms are no more than the entries, which measured about even
     * at twice that, and are capped where the probes alone cost too much.
     */
    private boolean filtersAnyOf(int termCount) {
        return skipper != null && skipper.kind() == BloomSkip.ID && termCount <= Math.min(skipper.entryCount(), ANY_OF_FILTER_MAX_TERMS);
    }

    /** Whether the skip region proves that no value matches, which spares a window over the column. */
    private boolean rulesOut(PlainSkipQuery query) throws IOException {
        if (skipper == null) {
            return false;
        }
        final PlainSkipKind.Reader bounds = PlainSkipKind.forId(skipper.kind()).newReader(skipper, numValues, skipIndex);
        return bounds.nextCandidate(0, query) >= bounds.entryCount();
    }

    private ColumnIterator presenceWithin(PlainSkipQuery query) throws IOException {
        final ColumnIterator presence = iterator();
        if (skipper == null) {
            return presence;
        }
        return new PlainRangePresence(
            presence,
            PlainSkipKind.forId(skipper.kind()).newReader(skipper, numValues, skipIndex),
            query,
            new PlainRangePresence.Slots() {
                @Override
                public long firstAddress(int rank) throws IOException {
                    return firstValueAddress(rank);
                }

                @Override
                public long count(int rank) throws IOException {
                    return valueCount(rank);
                }

                @Override
                public boolean oneSlotADocument() {
                    return hasValueAddresses() == false;
                }

                @Override
                public boolean everySlotHoldsAValue() {
                    return hasNullSlots == false;
                }
            }
        );
    }

    /** See {@link PlainValues.Reader#prefetch}. */
    @Override
    public boolean prefetchValues(int stage, long[] firsts, long[] counts, int count) throws IOException {
        if (values != null) {
            values.prefetch(firsts, counts, count);
        }
        return false;
    }

    @Override
    public int byteLengthAt(long valueAddress) throws IOException {
        return values.length(valueAddress);
    }

    /** Reads a page's lengths a block of stored lengths at a time; see {@link PlainValues.Reader#lengthsAt}. */
    @Override
    protected void byteLengthsOfPageRanks(int count, int[] counts, int[] lengths) throws IOException {
        assert pageable() : "a rank is a value address only in a pageable column";
        for (int i = 0; i < count; i++) {
            counts[i] = pageRanks[i] == ColumnIterator.NO_RANK ? 0 : 1;
        }
        if (values != null) {
            values.lengthsAt(pageRanks, count, lengths);
        }
    }

    /** Whether the slot at {@code valueAddress} is null, which its stored length says. */
    @Override
    public boolean isNullSlot(long valueAddress) throws IOException {
        return hasNullSlots && values.isNull(valueAddress);
    }

    /**
     * What one match decided about the last value it saw. A value read from the same stored bytes as the one
     * before it matches exactly as it did. Held per match rather than on the reader, since what it remembers is
     * the answer to one term.
     */
    private static final class LastSeen {
        private final BytesRef value = new BytesRef();
        private long identity = -1;
        private int length = -1;
        private boolean matched;
    }

    @Override
    public BytesRef valueAt(long valueAddress) throws IOException {
        if (isNullSlot(valueAddress)) {
            return null;
        }
        values.get(valueAddress, value);
        return value;
    }

    @Override
    public void transferValueAt(long valueAddress, BytesSink sink) throws IOException {
        values.transfer(valueAddress, sink);
    }

    @Override
    public boolean repeatsPreviousSlot(long valueAddress) throws IOException {
        return values.repeatsPrevious(valueAddress);
    }

    @Override
    protected DocIdSetIterator valueMatches(Predicate<BytesRef> matcher) throws IOException {
        final ColumnIterator presence = iterator();
        final BytesRef value = new BytesRef();
        final LastSeen lastSeen = new LastSeen();
        return TwoPhaseIterator.asDocIdSetIterator(new TwoPhaseIterator(presence) {
            @Override
            public boolean matches() throws IOException {
                final int rank = presence.rank();
                final long first = firstValueAddress(rank);
                final long count = valueCount(rank);
                if (count == 1) {
                    if (isNullSlot(first)) {
                        return false;
                    }
                    // A value repeating the one before it answers as it answered.
                    final long identity = values.read(first, value);
                    if (identity == lastSeen.identity && value.length == lastSeen.length) {
                        return lastSeen.matched;
                    }
                    final boolean matched = matcher.test(value);
                    lastSeen.identity = identity;
                    lastSeen.length = value.length;
                    lastSeen.matched = matched;
                    return matched;
                }
                for (long i = 0; i < count; i++) {
                    // A null is stored as no bytes, so without this it would be offered as an empty string.
                    if (isNullSlot(first + i)) {
                        continue;
                    }
                    values.get(first + i, value);
                    if (matcher.test(value)) {
                        return true;
                    }
                }
                return false;
            }

            @Override
            public float matchCost() {
                return 10f;
            }
        });
    }

    /**
     * Documents whose value equals {@code exact}, or starts with {@code prefix} when {@code exact} is null, in
     * two phases. The approximation is the documents holding a slot whose length could match, found a block of
     * stored lengths at a time; the confirmation compares the bytes. An empty term or prefix is settled by the
     * length, so its confirmation is free.
     */
    @Override
    protected DocIdSetIterator unorderedMatches(BytesRef prefix, BytesRef exact) throws IOException {
        final BytesRef target = exact != null ? exact : prefix;
        final SlotWindow window = lengthWindow(target.length, exact != null ? target.length : Integer.MAX_VALUE);
        final PlainSkipQuery query = exact != null ? PlainSkipQuery.term(exact) : PlainSkipQuery.prefix(prefix);
        if (rulesOut(query)) {
            return DocIdSetIterator.empty();
        }
        final ColumnIterator presence = presenceWithin(query);
        final PlainRangePresence region = presence instanceof PlainRangePresence kept ? kept : null;
        final Slots candidates = slotsHeld(window, presence);
        final boolean settled = target.length == 0;
        final LastSeen lastSeen = new LastSeen();
        return TwoPhaseIterator.asDocIdSetIterator(new TwoPhaseIterator(candidates) {
            @Override
            public boolean matches() throws IOException {
                if (settled || (region != null && region.accepted())) {
                    return true;
                }
                final long first = candidates.firstSlot();
                final long count = candidates.slotCount();
                for (long i = 0; i < count; i++) {
                    final long slot = first + i;
                    if (window.holds(slot) && matchesSlot(slot, prefix, exact, lastSeen)) {
                        return true;
                    }
                }
                return false;
            }

            @Override
            public float matchCost() {
                return settled ? 0f : target.length;
            }

            @Override
            public int docIDRunEnd() throws IOException {
                // Settled by the window, so every document of a run it holds matches.
                return settled ? candidates.docIDRunEnd() : super.docIDRunEnd();
            }

            @Override
            public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
                if (settled) {
                    candidates.intoBitSet(upTo, bitSet, offset);
                } else {
                    super.intoBitSet(upTo, bitSet, offset);
                }
            }
        });
    }

    /** Whether the value at {@code slot}, which is not null, matches; a value read from the same bytes as the last answers as it did. */
    private boolean matchesSlot(long slot, BytesRef prefix, BytesRef exact, LastSeen lastSeen) throws IOException {
        final long identity = values.read(slot, lastSeen.value);
        if (identity == lastSeen.identity && lastSeen.value.length == lastSeen.length) {
            return lastSeen.matched;
        }
        final boolean matched = matches(lastSeen.value, prefix, exact);
        lastSeen.identity = identity;
        lastSeen.length = lastSeen.value.length;
        lastSeen.matched = matched;
        return matched;
    }

    /** A null's code is below a repeat's and every length's, so every other code is a value. */
    @Override
    protected SlotWindow nonNullSlots() {
        return new SlotWindow(values.codes(), PlainValues.REPEAT, Long.MAX_VALUE);
    }

    /**
     * The slots whose value is {@code [min, max]} bytes long, compared on the stored codes. A null's code is
     * below every length's, so no range holds one; a repeat's code says nothing of its length, so it takes the
     * answer of the slot before it.
     */
    private SlotWindow lengthWindow(long min, long max) {
        return new SlotWindow(values.codes(), PlainValues.code(min), PlainValues.code(max)) {
            @Override
            protected void adjust(long[] block, int count, long[] bits) {
                // A block never starts with a repeat.
                for (int i = 1; i < count; i++) {
                    if (block[i] == PlainValues.REPEAT) {
                        final int before = i - 1;
                        if ((bits[before >>> 6] & (1L << before)) != 0) {
                            bits[i >>> 6] |= 1L << i;
                        } else {
                            bits[i >>> 6] &= ~(1L << i);
                        }
                    }
                }
            }
        };
    }

    @Override
    protected DocIdSetIterator unorderedRangeMatches(BytesRef lower, boolean includeLower, BytesRef upper, boolean includeUpper)
        throws IOException {
        final ColumnIterator presence = presenceWithin(PlainSkipQuery.range(lower, includeLower, upper, includeUpper));
        final PlainRangePresence region = presence instanceof PlainRangePresence kept ? kept : null;
        final LastSeen lastSeen = new LastSeen();
        return TwoPhaseIterator.asDocIdSetIterator(new TwoPhaseIterator(presence) {
            @Override
            public boolean matches() throws IOException {
                if (region != null && region.accepted()) {
                    return true;
                }
                return matchesRangeRank(presence.rank(), lower, includeLower, upper, includeUpper, lastSeen);
            }

            @Override
            public float matchCost() {
                return 10f;
            }
        });
    }

    private boolean matchesRangeRank(
        int rank,
        BytesRef lower,
        boolean includeLower,
        BytesRef upper,
        boolean includeUpper,
        LastSeen lastSeen
    ) throws IOException {
        final long first = firstValueAddress(rank);
        final long count = valueCount(rank);
        if (count == 1) {
            if (isNullSlot(first)) {
                return false;
            }
            final long identity = values.read(first, scratch);
            if (identity == lastSeen.identity && scratch.length == lastSeen.length) {
                return lastSeen.matched;
            }
            final boolean matched = inRange(scratch, lower, includeLower, upper, includeUpper);
            lastSeen.identity = identity;
            lastSeen.length = scratch.length;
            lastSeen.matched = matched;
            return matched;
        }
        for (long i = 0; i < count; i++) {
            final BytesRef v = valueAt(first + i);
            if (v != null && inRange(v, lower, includeLower, upper, includeUpper)) {
                return true;
            }
        }
        return false;
    }

    @Override
    protected DocIdSetIterator unorderedAnyOfMatches(NavigableSet<BytesRef> terms, Set<BytesRef> membership) throws IOException {
        final ColumnIterator presence;
        if (filtersAnyOf(terms.size())) {
            final long[] hashes = new long[terms.size()];
            int at = 0;
            for (BytesRef term : terms) {
                hashes[at++] = Hash64.ofBytes(term);
            }
            final PlainSkipQuery query = PlainSkipQuery.anyOf(MembershipProbe.of(hashes));
            if (rulesOut(query)) {
                return DocIdSetIterator.empty();
            }
            presence = presenceWithin(query);
        } else {
            presence = iterator();
        }
        final LastSeen lastSeen = new LastSeen();
        return TwoPhaseIterator.asDocIdSetIterator(new TwoPhaseIterator(presence) {
            @Override
            public boolean matches() throws IOException {
                return matchesAnyOfRank(presence.rank(), membership, lastSeen);
            }

            @Override
            public float matchCost() {
                return 10f;
            }
        });
    }

    private boolean matchesAnyOfRank(int rank, Set<BytesRef> terms, LastSeen lastSeen) throws IOException {
        final long first = firstValueAddress(rank);
        final long count = valueCount(rank);
        if (count == 1) {
            if (isNullSlot(first)) {
                return false;
            }
            final long identity = values.read(first, scratch);
            if (identity == lastSeen.identity && scratch.length == lastSeen.length) {
                return lastSeen.matched;
            }
            final boolean matched = terms.contains(scratch);
            lastSeen.identity = identity;
            lastSeen.length = scratch.length;
            lastSeen.matched = matched;
            return matched;
        }
        for (long i = 0; i < count; i++) {
            final BytesRef v = valueAt(first + i);
            if (v != null && terms.contains(v)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Consecutive equal values take one entry in the page, so a column made of runs takes one a run rather than
     * one a document.
     */
    @Override
    protected boolean appendPage(int docCount, StringBlockSink sink) throws IOException {
        if (pageOfOneApiece()) {
            // One value a document and every one of them present: the page is the documents, with none of the
            // accounting below.
            return appendSingleValuedPage(docCount, null, docCount, sink);
        }
        if (pageable()) {
            // One value a document, some documents holding none: the present ones are read as above, and the counts
            // say which documents they belong to.
            return appendSingleValuedPage(compactPresentRanks(docCount), pageValueCounts, docCount, sink);
        }
        final int values = countPageValues(docCount);
        growPageValues(Math.max(values, 1));
        pageBytesLength = 0;
        startPageSlots(values);
        int slots = 0;
        int at = 0;
        for (int i = 0; i < docCount; i++) {
            final int rank = pageRanks[i];
            if (rank == ColumnIterator.NO_RANK) {
                continue;
            }
            final long first = firstValueAddress(rank);
            final long held = valueCount(rank);
            for (long s = 0; s < held; s++) {
                final long address = first + s;
                if (isNullSlot(address)) {
                    continue;
                }
                this.values.get(address, scratch);
                final int slot = pageSlotFor(scratch, slots);
                if (slot == slots) {
                    slots++;
                }
                pageOrdinals[at++] = slot;
            }
        }
        assert at == values : "wrote " + at + " values, counted " + values;
        point(pageDictionary, slots);
        if ((long) slots * MIN_PAGE_REPEAT > values) {
            for (int i = 0; i < values; i++) {
                pageValues[i] = pageDictionary[pageOrdinals[i]];
            }
            appendGathered(sink, values, pageValueCounts, docCount);
            return true;
        }
        sink.appendOrdinals(pageOrdinals, values, pageValueCounts, docCount, pageDictionary, slots);
        return true;
    }

    /** A page of a column holding one value a document, which is the shape a run-encoded column pays off on. */
    private boolean appendSingleValuedPage(int count, int[] counts, int docCount, StringBlockSink sink) throws IOException {
        if (valuesWorthNaming == false) {
            return appendSingleValuedPageAsValues(count, counts, docCount, sink);
        }
        growPageValues(count);
        pageBytesLength = 0;
        startPageSlots(count);
        int slots = 0;
        long previous = -1;
        int previousLength = -1;
        int previousSlot = -1;
        for (int i = 0; i < count; i++) {
            final long identity = values.read(pageRanks[i], scratch);
            // A value read from the same stored bytes as the one before it is a repeat without looking at them.
            if (previousSlot < 0 || identity != previous || scratch.length != previousLength) {
                // The slot before is the only one a column in term order can be repeating, so it is compared
                // before anything is hashed, and a column in term order then hashes once a run rather than once
                // a value. A value the page held earlier is found by its bytes, or it would take two slots.
                final int slot = previousSlot >= 0 && pageSlotHolds(previousSlot, scratch) ? previousSlot : pageSlotFor(scratch, slots);
                if (slot == slots) {
                    slots++;
                }
                previous = identity;
                previousLength = scratch.length;
                previousSlot = slot;
            }
            pageOrdinals[i] = previousSlot;
        }
        point(pageDictionary, slots);
        // As many entries as documents is no shorter as ordinals than as values.
        if ((long) slots * MIN_PAGE_REPEAT > count) {
            for (int i = 0; i < count; i++) {
                pageValues[i] = pageDictionary[pageOrdinals[i]];
            }
            appendGathered(sink, count, counts, docCount);
            return true;
        }
        sink.appendOrdinals(pageOrdinals, count, counts, docCount, pageDictionary, slots);
        return true;
    }

    /**
     * The same page for a column whose values do not repeat, where a dictionary would be built and never read. Each
     * value is handed to the sink where the column holds it, so nothing is gathered or hashed.
     */
    private boolean appendSingleValuedPageAsValues(int count, int[] counts, int docCount, StringBlockSink sink) throws IOException {
        try (StringBlockSink.Values out = sink.values(count, counts, docCount)) {
            for (int i = 0; i < count; i++) {
                values.get(pageRanks[i], scratch);
                out.append(scratch);
            }
            out.finish();
        }
        return true;
    }
}
