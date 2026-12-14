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
import org.apache.lucene.util.ArrayUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;
import org.apache.lucene.util.FixedBitSet;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.columnar.numeric.NumericColumnReader;
import org.elasticsearch.columnar.substrate.BytesSink;
import org.elasticsearch.columnar.substrate.ColumnInputs;
import org.elasticsearch.columnar.substrate.ColumnIterator;
import org.elasticsearch.columnar.substrate.ColumnIteratorReader;
import org.elasticsearch.columnar.substrate.ColumnPrefetcher;
import org.elasticsearch.lucene.store.DocRanks;
import org.elasticsearch.simdvec.ESVectorUtil;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.NavigableSet;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Reads a string column written by {@link StringColumnWriter}, single- or multi-valued.
 *
 * <p>Slots are addressed by <b>value address</b> — a slot's 0-based position in the column's block-encoded
 * store, in {@code [0, numValues)}. A document maps to its value addresses through {@link #iterator()}: a
 * single-valued column maps a document's rank straight to its value address, while a multi-valued one looks
 * the range up in the value-address table.
 *
 * <p>A null slot holds an address like any other, and {@link #isNullSlot} says whether one does — but the two
 * layouts answer it differently, which is why it is theirs to answer. A dictionary column names a null with a
 * reserved ordinal, so the ordinal already read to resolve the value settles it. A plain column has no spare
 * byte string to mean null with, so it stores a null as a code of its own in its lengths.
 *
 * <p>A column either stores its values or names them with ordinals into a dictionary, and the two answer
 * every read and every filter differently. This holds what does not depend on that choice: how documents map
 * to ranks, how a page is built up and handed to a sink, and how a column in term order is bisected. What
 * does depend on it is {@link PlainStringColumnReader} and {@link DictionaryStringColumnReader}, and
 * {@link #open} picks between them from the metadata.
 */
public abstract sealed class StringColumnReader implements ColumnPrefetcher.Column permits PlainStringColumnReader,
    DictionaryStringColumnReader {

    private final StringColumnMetadata meta;
    private final ColumnIteratorReader iteratorReader;
    private final int blockSize;

    /**
     * Where each document's slots begin, and one past the last; null when every document holds exactly one
     * slot and a document's value address is therefore its rank.
     */
    /** Null when the slots are in step with the documents, so a rank is its own value address. */
    private final SlotAddressReader addresses;

    /** Held so a summary can be read on demand; a merge reads it, an ordinary search never does. */
    protected final ColumnInputs inputs;

    /** Whether the page last resolved holds a document with no value; see {@link #ranksOfAll}. */
    protected boolean pageHasAbsent;

    /** Carried across page reads, which arrive in document order; see {@link #ranksOfAll}. */
    private ColumnIterator pageIterator;
    private int pageIteratorThrough = -1;

    protected final BytesRef value = new BytesRef();
    protected final BytesRef scratch = new BytesRef();

    /**
     * A page's own storage, reused between calls. Nothing here grows with the column or the dictionary,
     * only with the largest page asked for.
     */
    protected static final int MIN_PAGE_REPEAT = 2;
    protected int[] pageRanks = new int[0];
    /** Values each document of the page holds, its nulls not counted. */
    protected int[] pageValueCounts = new int[0];
    /** Where each of the page's values is, which is a document's rank only where the column holds one apiece. */
    protected long[] pageValueAddresses = new long[0];
    protected int[] pageOrdinals = new int[0];
    protected BytesRef[] pageValues = new BytesRef[0];
    protected BytesRef[] pageDictionary = new BytesRef[0];
    private int[] pageStarts = new int[0];
    private int[] pageLengths = new int[0];
    private byte[] pageBytes = new byte[0];
    protected int pageBytesLength;

    private static final long BYTES_REF_BYTES = RamUsageEstimator.NUM_BYTES_OBJECT_REF + RamUsageEstimator.shallowSizeOfInstance(
        BytesRef.class
    );

    /** Charged before the page's storage grows; see {@link #readBlock}. */
    private PageBudget budget = PageBudget.UNLIMITED;
    private boolean budgetBound;

    /** The running extreme, held so comparing one value against another survives the buffer being reused. */
    private final BytesRefBuilder extremeSoFar = new BytesRefBuilder();

    // A page's slots found by the bytes in them, so a value the page already holds is one slot and not two.
    // Stamped by generation rather than cleared, as the ordinal slots of a dictionary column are.
    private int[] slotByHash = new int[0];
    private int[] slotStamp = new int[0];
    private int slotGeneration;
    private int slotMask;

    StringColumnReader(StringColumnMetadata meta, ColumnInputs inputs, int blockSize) throws IOException {
        this.meta = meta;
        this.inputs = inputs;
        this.blockSize = blockSize;
        this.iteratorReader = new ColumnIteratorReader(meta.iterator(), inputs.addressing());
        this.addresses = meta.hasValueAddresses() ? new SlotAddressReader(meta.addressing(), meta.numDocsWithField(), inputs) : null;
    }

    /** A reader for {@code meta}, which decides whether the column has a dictionary to read through. */
    public static StringColumnReader open(StringColumnMetadata meta, ColumnInputs inputs, IndexInput skipIndex) throws IOException {
        return switch (meta) {
            case StringColumnMetadata.Dictionary column -> new DictionaryStringColumnReader(column, inputs, skipIndex);
            case StringColumnMetadata.Plain column -> new PlainStringColumnReader(column, inputs, skipIndex);
        };
    }

    /** A fresh iterator over the documents that have a value; positioned by {@link ColumnIterator#rank()}. */
    public ColumnIterator iterator() throws IOException {
        return iteratorReader.iterator();
    }

    @Override
    public DocRanks ranks() {
        return iteratorReader.ranks();
    }

    /** The slot counts are located from the navigation file, so nothing is prefetched before the ranks are known. */
    @Override
    public boolean prefetchTables() {
        return false;
    }

    @Override
    public boolean prefetchValueAddresses(long[] ranks, int count) throws IOException {
        return addresses != null && addresses.prefetch(ranks, count);
    }

    /**
     * Whether a document's value address has to be looked up rather than being its rank. False only when the
     * column holds exactly one slot per document.
     */
    public boolean hasValueAddresses() {
        return addresses != null;
    }

    /**
     * Whether some document holds more than one slot. A null slot counts, so this is true of a column some
     * document of which holds one value beside a null: it says a document may hold several values, not that one does.
     */
    public boolean multiValued() {
        return meta.multiValued();
    }

    /**
     * Whether a page can carry this column's slots. A page holds one entry a document, addressed by the
     * document's rank, and has no shape for a slot that holds nothing. So it needs both that a rank is its
     * own value address — which a document holding several slots breaks, and one holding none breaks just as
     * much — and that every slot it addresses has a value.
     *
     * <p>The two are separate questions, and neither implies the other. A document whose only slot is null
     * leaves the slots and the documents in step, so such a column is addressed by rank and still has a slot
     * a page cannot describe; a column of empty arrays has no null in it and has still stopped being
     * addressed by rank.
     */
    protected boolean pageable() {
        return meta.hasValueAddresses() == false && meta.hasNullSlots() == false;
    }

    /** Whether every document of the page just resolved holds exactly one value. */
    protected boolean pageOfOneApiece() {
        return pageable() && pageHasAbsent == false;
    }

    /**
     * For a column holding one value a document, moves the page's present ranks to its front and marks each document
     * holding one or none in {@link #pageValueCounts}, so the page keeps the single-valued read and its documents
     * without a value arrive holding none. Answers how many documents hold a value.
     */
    protected int compactPresentRanks(int docCount) {
        int present = 0;
        for (int i = 0; i < docCount; i++) {
            final int rank = pageRanks[i];
            if (rank == ColumnIterator.NO_RANK) {
                pageValueCounts[i] = 0;
            } else {
                pageValueCounts[i] = 1;
                pageRanks[present++] = rank;
            }
        }
        return present;
    }

    /**
     * How many values each document of the page holds, filling {@link #pageValueCounts} and answering the total. A
     * document's nulls are not among them: a null is not a value a page can carry, so it is dropped and a document
     * left holding none is a document with nothing to offer.
     */
    protected int countPageValues(int docCount) throws IOException {
        int total = 0;
        for (int i = 0; i < docCount; i++) {
            final int rank = pageRanks[i];
            if (rank == ColumnIterator.NO_RANK) {
                // No value for this document, so it holds none.
                pageValueCounts[i] = 0;
                continue;
            }
            final long first = firstValueAddress(rank);
            final long slots = valueCount(rank);
            int values = 0;
            for (long s = 0; s < slots; s++) {
                if (isNullSlot(first + s) == false) {
                    values++;
                }
            }
            pageValueCounts[i] = values;
            total += values;
        }
        return total;
    }

    /** The value address of a document's first slot, given its rank. */
    @Override
    public long firstValueAddress(int rank) throws IOException {
        return addresses == null ? rank : addresses.firstValueAddress(rank);
    }

    /** The number of slots a document has, given its rank; null slots are counted. */
    @Override
    public long valueCount(int rank) throws IOException {
        return addresses == null ? 1 : addresses.valueCount(rank);
    }

    /**
     * Charges the page budget for storage about to be taken. Called before the allocation, so a budget with
     * no room for it refuses while the reader still holds nothing it has not accounted for.
     */
    protected void charge(long bytes) {
        budget.charge(bytes);
    }

    /**
     * The length in bytes of the value at {@code valueAddress}, which must not be null. Read off the value
     * unless the column keeps its lengths apart.
     */
    public int byteLengthAt(long valueAddress) throws IOException {
        return valueAt(valueAddress).length;
    }

    /** The shortest value the column holds, in bytes, or {@code -1} when it holds none. */
    public int minLength() {
        return meta.minLength();
    }

    /** The longest value the column holds, in bytes, or {@code -1} when it holds none. */
    public int maxLength() {
        return meta.maxLength();
    }

    /**
     * Whether the slot at {@code valueAddress} is null rather than a value. How that is recorded is the
     * layout's own, so answering it is too — see {@link PlainStringColumnReader} and
     * {@link DictionaryStringColumnReader}.
     */
    public abstract boolean isNullSlot(long valueAddress) throws IOException;

    /**
     * The value at {@code valueAddress} in {@code [0, numValues)}, or null when that slot is null. The
     * returned {@link BytesRef} points into a buffer this reader reuses, so it is only valid until the next
     * call.
     *
     * <p>Null rather than a zero-length value, so a caller reading bytes cannot mistake a null for an empty
     * string, which is the same contract the write-path cursor keeps — see {@link StringColumnValues#value()}.
     * {@link #isNullSlot} remains for a caller that wants the question without the bytes.
     */
    public abstract BytesRef valueAt(long valueAddress) throws IOException;

    /** Whether the slot at {@code valueAddress} is stored as a repeat of the value before it. */
    public boolean repeatsPreviousSlot(long valueAddress) throws IOException {
        return false;
    }

    /** Hands the value at {@code valueAddress}, which must not be null, to {@code sink}, a piece at a time where the layout can. */
    public void transferValueAt(long valueAddress, BytesSink sink) throws IOException {
        final BytesRef value = valueAt(valueAddress);
        sink.append(value.bytes, value.offset, value.length);
    }

    /** Whether this column recorded what it surveyed, so a merge need not read its values again. */
    public boolean hasSummary() {
        return meta.hasSummary();
    }

    /** The values the summary's counts are a share of. */
    public long summaryValues() {
        return meta.hasSummary() ? meta.summary().numValues() : 0;
    }

    /** Whether the summary carries terms of its own, or only the numbers bounding what one could name. */
    public boolean hasSummaryTerms() {
        return meta.hasSummary() && meta.summary().hasTerms();
    }

    /** What this column recorded about the most a dictionary could name on it, if it recorded anything. */
    public BestCoverage bestCoverage() {
        return meta.hasSummary() ? meta.summary().bestCoverage() : BestCoverage.UNKNOWN;
    }

    /**
     * The summarised terms and how often each was seen. The counts are the survey's and so are lower
     * bounds, which is what makes a vocabulary combined from several of them under-state its coverage
     * rather than over-state it. A column that recorded only the numbers leaves both lists untouched.
     */
    public void readSummary(List<BytesRef> terms, List<Long> counts) throws IOException {
        final StringColumnMetadata.Summary summary = meta.summary();
        if (summary.hasTerms() == false) {
            return;
        }
        final ValueStream.Reader source = summary.terms() == null ? summarisedTerms() : summary.terms().open(inputs);
        final int size = summary.terms() == null ? summarisedTermCount() : Math.toIntExact(summary.terms().numValues());
        SummaryFormat.read(summary, inputs, source, size, terms, counts);
    }

    /**
     * The dictionary's terms in byte order, addressable by position for a seek, or null on a column with no
     * dictionary. Callers can bisect it and read a prefix's run without touching the column's values, which is
     * what makes a prefix lookup cheap. It holds the terms the dictionary names and nothing else, so a value
     * that escaped it is not here.
     *
     * <p>The reader is shared with this column's own reads and keeps a decoded block, so it is for one
     * thread at a time, like the column.
     */
    public ValueStream.Reader dictionaryTerms() {
        return null;
    }

    /**
     * The terms the summary stored of its own, in byte order, or null when the column recorded none. A
     * dictionary column whose summary is its dictionary answers null here; read {@link #dictionaryTerms}
     * instead. Like the dictionary, the terms are the frequent ones: a rare value may be missing.
     */
    public ValueStream.Reader summaryTerms() throws IOException {
        final StringColumnMetadata.Summary summary = meta.summary();
        if (summary == null || summary.terms() == null) {
            return null;
        }
        return summary.terms().open(inputs);
    }

    /**
     * The most bytes of summary counts {@link #namesEveryValue} will read to prove a column complete. Past this the
     * proof is not attempted and the column is reported as not proven, which is the safe answer, so a request that
     * asked for a cheap answer never pays for a long pass over a large summary.
     */
    static final long MAX_COUNTS_BYTES_TO_PROVE_COMPLETE = 64 * 1024;

    /**
     * Whether {@link #dictionaryTerms} and {@link #summaryTerms} together name every non-null value of this column,
     * so a list of terms built from them leaves nothing out. A false answer means the lists may be missing values,
     * not that they are.
     *
     * <p>Two things prove it. A dictionary that left no value to escape names all of them. Otherwise the summary's
     * counts, which never exceed how often a term occurs, add up to the number of values it was taken over: then no
     * occurrence is left unaccounted for, so no term is missing. A merge that dropped rare terms makes the counts
     * add up to less, and is reported as not proven. A column with no summary, or one too large to read cheaply,
     * is not proven either.
     */
    public boolean namesEveryValue() throws IOException {
        return namesEveryValue(MAX_COUNTS_BYTES_TO_PROVE_COMPLETE);
    }

    /** {@link #namesEveryValue()} with the counts cap given, so a test can reach it without writing a summary that large. */
    boolean namesEveryValue(long maxCountsBytes) throws IOException {
        if (hasDictionary() && escapeCount() == 0) {
            return true;
        }
        final long nonNullValues = meta.numValues() - meta.numNullSlots();
        if (nonNullValues == 0) {
            return true;
        }
        final StringColumnMetadata.Summary summary = meta.summary();
        if (summary == null || summary.hasTerms() == false || summary.countsLength() > maxCountsBytes) {
            return false;
        }
        if (summary.numValues() != nonNullValues) {
            return false;
        }
        // Cloned rather than read in place: the caller's own reads are interleaved with these.
        final IndexInput in = inputs.data().clone();
        in.seek(summary.countsOffset());
        final long end = summary.countsOffset() + summary.countsLength();
        long counted = 0;
        while (in.getFilePointer() < end) {
            counted += in.readVLong();
            if (counted > nonNullValues) {
                return false;
            }
        }
        return counted == nonNullValues;
    }

    /** What a summary that stored no terms of its own is read from, which only a dictionary column has. */
    protected ValueStream.Reader summarisedTerms() {
        return null;
    }

    /** How many terms {@link #summarisedTerms} holds. */
    protected int summarisedTermCount() {
        return 0;
    }

    /** How many terms the dictionary holds, or zero on a column that stores its values. */
    public int dictionarySize() {
        return 0;
    }

    /**
     * Whether the column's values arrive in non-decreasing term order, as under an index sort on this
     * field. A term is then one contiguous run of ranks, which can be found by bisection.
     */
    public boolean valuesSorted() {
        return meta.valuesSorted();
    }

    /**
     * The largest or smallest value a document holds, or null when it holds none - its slots were all null, or it has
     * no slot at all. The returned {@link BytesRef} is only valid until the next call.
     *
     * <p>Compared here as bytes, which is all a column that stores its values can do.
     * {@link DictionaryStringColumnReader} decides it over ordinals instead, and reads one term rather than all of
     * them.
     */
    public BytesRef extreme(int rank, boolean max, BytesRef dst) throws IOException {
        final long first = firstValueAddress(rank);
        final long count = valueCount(rank);
        boolean found = false;
        for (long i = 0; i < count; i++) {
            final BytesRef value = valueAt(first + i);
            if (value == null) {
                continue;
            }
            // Copied rather than pointed at: the next read reuses the buffer this one came back in.
            if (found == false || (max ? value.compareTo(extremeSoFar.get()) > 0 : value.compareTo(extremeSoFar.get()) < 0)) {
                extremeSoFar.copyBytes(value);
                found = true;
            }
        }
        if (found == false) {
            return null;
        }
        dst.bytes = extremeSoFar.bytes();
        dst.offset = 0;
        dst.length = extremeSoFar.length();
        return dst;
    }

    /** Whether this column names its values with ordinals rather than storing them. */
    public boolean hasDictionary() {
        return false;
    }

    /** How many values the dictionary did not name. */
    public long escapeCount() {
        return 0;
    }

    /** What this column's values would occupy stored plainly, which a decision about it is weighed against. */
    public long valueBytes() {
        return meta.valueBytes();
    }

    /**
     * Documents whose value is {@code term}.
     *
     * <p>A column ranked by document id whose values are in order answers with the documents themselves.
     * Every other shape carries a check as a {@link TwoPhaseIterator} that {@link TwoPhaseIterator#unwrap}
     * returns. A caller working one range of documents at a time has to take that check and stop where its
     * range does: advancing the iterator alone looks for a match until it finds one, so a range holding
     * none pays for the rest of the column.
     */
    public DocIdSetIterator matchTerm(BytesRef term) throws IOException {
        return matching(term, term);
    }

    /** Documents holding a value that starts with {@code prefix}, answered as {@link #matchTerm} is. */
    public DocIdSetIterator matchPrefix(BytesRef prefix) throws IOException {
        return matching(prefix, null);
    }

    /**
     * Documents holding a value in the byte range defined by {@code lower} and {@code upper}, with each
     * bound optionally inclusive or exclusive. A null bound is open: a null {@code lower} matches any
     * value down to the minimum, a null {@code upper} matches any value up to the maximum.
     *
     * <p>Answered as {@link #matchTerm} is: a {@link TwoPhaseIterator} for unordered columns, and a
     * rank-range iterator for a column whose values arrive in term order.
     */
    public DocIdSetIterator matchRange(BytesRef lower, boolean includeLower, BytesRef upper, boolean includeUpper) throws IOException {
        if (numDocsWithField() == 0) {
            return DocIdSetIterator.empty();
        }
        if (valuesSorted() && hasValueAddresses() == false) {
            final SortedWindows windows = sortedWindows(PlainSkipQuery.range(lower, includeLower, upper, includeUpper));
            return documents(sortedRangeByBounds(lower, includeLower, upper, includeUpper, windows));
        }
        return unorderedRangeMatches(lower, includeLower, upper, includeUpper);
    }

    /**
     * Documents holding a value that is a member of {@code terms}.
     *
     * <p>On a column whose values arrive in term order each term is one run of ranks, found by bisection, and
     * the answer is those runs; no value outside the bisections is read. Where the column keeps separators, each
     * bisection is confined to the chunks its term can fall in, as for {@link #matchTerm}.
     *
     * <p>On a {@code DICTIONARY} column the terms are resolved to ordinals, either by bisecting the dictionary
     * once per term or by reading every term once, and the ordinals then drive the bulk ordinal path. Where
     * nothing escaped and the ordinals form few runs, those runs answer the documents outright; otherwise a
     * bitset of them is probed per value. Escaped values are compared by bytes. When no term appears in the
     * dictionary and the column has no escapes, the result is empty without visiting any document.
     *
     * <p>On a {@code PLAIN} column the values are compared directly, which is what {@link #match} would do
     * with a set membership predicate.
     *
     * <p>The set's own comparator cannot change the answer. A set iterating in byte order costs less, since
     * each term is then resolved from where the one before it stopped, but any order is answered the same.
     *
     * <p>{@code membership} holds the same terms, for the paths that decide a value by lookup rather than by
     * order. The caller owns it so that a query builds it once rather than once a segment.
     */
    public DocIdSetIterator matchAnyOf(NavigableSet<BytesRef> terms, Set<BytesRef> membership) throws IOException {
        if (numDocsWithField() == 0 || terms.isEmpty()) {
            return DocIdSetIterator.empty();
        }
        if (valuesSorted() && hasValueAddresses() == false) {
            return documents(sortedRangesOfTerms(terms));
        }
        return unorderedAnyOfMatches(terms, membership);
    }

    /** Documents whose value is in {@code terms}, for a column that knows how its values are reached. */
    protected abstract DocIdSetIterator unorderedAnyOfMatches(NavigableSet<BytesRef> terms, Set<BytesRef> membership) throws IOException;

    /**
     * Documents holding a value that has {@code term} somewhere inside it.
     *
     * <p>Order says nothing about what a value contains, so a column in term order is no help here and the
     * values are looked at either way.
     */
    public DocIdSetIterator matchContains(BytesRef term) throws IOException {
        if (meta.numDocsWithField() == 0) {
            return DocIdSetIterator.empty();
        }
        return containsMatches(term);
    }

    /** Documents holding a value with {@code term} inside it; by default every distinct value is tested. */
    protected DocIdSetIterator containsMatches(BytesRef term) throws IOException {
        return valueMatches(value -> ESVectorUtil.contains(value.bytes, value.offset, value.length, term.bytes, term.offset, term.length));
    }

    /**
     * Documents holding a value {@code matcher} accepts.
     *
     * <p>The test is opaque, so nothing about the order of the values narrows it and every distinct value has
     * to be offered. What the column's shape decides is how many that is: a dictionary column asks once a
     * term and lets every value naming it inherit the answer, a column of runs asks once a run, and a column
     * of neither asks once a value. A caller that knows more than a predicate says, a term or a prefix,
     * should say so through {@link #matchTerm} or {@link #matchPrefix} instead, which can bisect.
     *
     * <p>The {@link BytesRef} handed to {@code matcher} points into a buffer this reader reuses, so it is
     * only valid for the duration of the call.
     */
    public DocIdSetIterator match(Predicate<BytesRef> matcher) throws IOException {
        if (meta.numDocsWithField() == 0) {
            return DocIdSetIterator.empty();
        }
        return valueMatches(matcher);
    }

    /** Documents holding a value {@code matcher} accepts, for a column that knows how its values are reached. */
    protected abstract DocIdSetIterator valueMatches(Predicate<BytesRef> matcher) throws IOException;

    /**
     * Documents whose value equals {@code exact}, or starts with {@code prefix} when {@code exact} is null.
     *
     * <p>A column written in term order puts every match in one run, so bisecting the values finds its ends
     * and the answer costs the column's logarithm, whichever way the values are stored. Anything else is
     * answered by the column's own shape.
     */
    private DocIdSetIterator matching(BytesRef prefix, BytesRef exact) throws IOException {
        if (meta.numDocsWithField() == 0) {
            return DocIdSetIterator.empty();
        }
        // Bisected by rank, which is a value address only where the slots and the documents are in step.
        // That is a stricter question than being single-valued: a document holding no slot at all — an empty
        // array — leaves fewer slots than documents, so a rank runs past the end of the addresses while
        // multiValued() is still false. A column holding a null is never sorted, so the bisection also never
        // meets a slot with no value to compare.
        if (meta.valuesSorted() && meta.hasValueAddresses() == false) {
            final SortedWindows windows = sortedWindows(
                exact != null ? PlainSkipQuery.range(exact, true, exact, true) : PlainSkipQuery.prefix(prefix)
            );
            return documents(sortedRange(prefix, exact, 0, windows));
        }
        return unorderedMatches(prefix, exact);
    }

    /** The match a column with no order to bisect answers with: over ordinals, or over the values. */
    protected abstract DocIdSetIterator unorderedMatches(BytesRef prefix, BytesRef exact) throws IOException;

    /** Documents in the byte range, for a column with no order to bisect directly. */
    protected abstract DocIdSetIterator unorderedRangeMatches(BytesRef lower, boolean includeLower, BytesRef upper, boolean includeUpper)
        throws IOException;

    /**
     * The ranks holding the term, or the prefix, in a column whose values arrive in order. Their ends are
     * found by bisection over the values, which needs only the order and no ordinals: a term costs a couple
     * of dozen block reads instead of a comparison per document.
     */
    private RankRange sortedRange(BytesRef prefix, BytesRef exact, int from, SortedWindows windows) throws IOException {
        if (windows.isNone()) {
            return new RankRange(from, from);
        }
        final int count = meta.numDocsWithField();
        final BytesRef target = exact != null ? exact : prefix;
        final int first = firstAtLeast(target, Math.max(from, windows.startLow()), windows.startHigh(), from > 0);
        // NOTE: an empty range still reports where the search stopped, which bounds the next target below.
        if (first == count || matches(valueAt(first), prefix, exact) == false) {
            return new RankRange(first, first);
        }
        return new RankRange(first, runEnd(first, prefix, exact, windows.endLow(), windows.endHigh()));
    }

    /**
     * Where the ends of a match can lie in a column whose values arrive in term order, as inclusive ranks. The first
     * rank at or after the lower end is in {@code [startLow, startHigh]}, and the rank after the last match is in
     * {@code [endLow, endHigh]}, so a bisection for either end reads no value outside its range.
     */
    protected record SortedWindows(int startLow, int startHigh, int endLow, int endHigh) {

        /** A window that proves the query matches nothing. */
        static final SortedWindows NONE = new SortedWindows(1, 0, 1, 0);

        static SortedWindows whole(int count) {
            return new SortedWindows(0, count, 0, count);
        }

        boolean isNone() {
            return startLow > startHigh;
        }
    }

    /** The windows a query can be confined to; the whole column unless the layout can say better. */
    protected SortedWindows sortedWindows(PlainSkipQuery query) throws IOException {
        return SortedWindows.whole(meta.numDocsWithField());
    }

    /**
     * The rank one past the run starting at {@code first}, whose value is known to match. Doubling the step
     * before bisecting the bracket keeps the reads next to {@code first}, where a short run ends, rather
     * than bisecting the whole column above it. The rank after the run is at least {@code endLow}, so every
     * rank before it matches and the doubling starts there when that is past {@code first}.
     */
    private int runEnd(int first, BytesRef prefix, BytesRef exact, int endLow, int count) throws IOException {
        final int from = Math.max(first, endLow - 1);
        int lo = from;
        long step = 1;
        int hi = (int) Math.min(from + step, count);
        while (hi < count && matches(valueAt(hi), prefix, exact)) {
            lo = hi;
            step <<= 1;
            hi = (int) Math.min(from + step, count);
        }
        while (lo + 1 < hi) {
            final int mid = lo + ((hi - lo) >>> 1);
            if (matches(valueAt(mid), prefix, exact)) {
                lo = mid;
            } else {
                hi = mid;
            }
        }
        return hi;
    }

    /**
     * The ranks a match covers, as {@code [from, to)}. Turning it into documents is {@link #documents}' work.
     */
    protected record RankRange(int from, int to) {
        static final RankRange EMPTY = new RankRange(0, 0);

        boolean isEmpty() {
            return from >= to;
        }
    }

    /**
     * The ranks whose values fall in the byte range, for a column whose values arrive in term order.
     * Both bisections run over the column's sorted values and cost a handful of block reads each.
     */
    private RankRange sortedRangeByBounds(BytesRef lower, boolean includeLower, BytesRef upper, boolean includeUpper, SortedWindows windows)
        throws IOException {
        if (windows.isNone()) {
            return RankRange.EMPTY;
        }
        final int count = numDocsWithField();

        int from;
        if (lower == null) {
            from = 0;
        } else {
            from = firstAtLeast(lower, windows.startLow(), windows.startHigh(), false);
            if (includeLower == false && from < count && valueAt(from).compareTo(lower) == 0) {
                int lo = from;
                int hi = windows.startHigh();
                while (lo < hi) {
                    final int mid = (lo + hi) >>> 1;
                    if (valueAt(mid).compareTo(lower) <= 0) {
                        lo = mid + 1;
                    } else {
                        hi = mid;
                    }
                }
                from = lo;
            }
        }
        if (from >= count) {
            return RankRange.EMPTY;
        }

        int to;
        if (upper == null) {
            to = count;
        } else {
            int lo = Math.max(from, windows.endLow());
            int hi = Math.max(lo, windows.endHigh());
            while (lo < hi) {
                final int mid = (lo + hi) >>> 1;
                final int cmp = valueAt(mid).compareTo(upper);
                if (includeUpper ? cmp <= 0 : cmp < 0) {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            to = lo;
        }
        return new RankRange(from, to);
    }

    /**
     * The runs of ranks holding each of {@code terms}, for a column whose values arrive in term order, ascending
     * and disjoint. Terms the column does not hold contribute nothing.
     *
     * <p>Each search starts where the one before it stopped, so an ascending set costs one forward pass over
     * the values rather than one bisection of the column per term. A term that does not follow its
     * predecessor drops that bound, and the runs are ordered afterwards, so any order is answered correctly.
     */
    private List<RankRange> sortedRangesOfTerms(NavigableSet<BytesRef> terms) throws IOException {
        final List<RankRange> ranges = new ArrayList<>();
        BytesRef previous = null;
        int from = 0;
        for (BytesRef term : terms) {
            if (previous != null && previous.compareTo(term) >= 0) {
                from = 0;
            }
            previous = term;
            final RankRange range = sortedRange(term, term, from, sortedWindows(PlainSkipQuery.range(term, true, term, true)));
            from = range.to();
            if (range.isEmpty() == false) {
                ranges.add(range);
            }
        }
        ranges.sort(Comparator.comparingInt(RankRange::from));
        return ranges;
    }

    /** Whether {@code value} falls within the byte range defined by the given bounds. */
    static boolean inRange(BytesRef value, BytesRef lower, boolean includeLower, BytesRef upper, boolean includeUpper) {
        if (lower != null) {
            final int cmp = value.compareTo(lower);
            if (cmp < 0 || (cmp == 0 && includeLower == false)) {
                return false;
            }
        }
        if (upper != null) {
            final int cmp = value.compareTo(upper);
            if (cmp > 0 || (cmp == 0 && includeUpper == false)) {
                return false;
            }
        }
        return true;
    }

    /**
     * The first rank at or after {@code from} whose value sorts at or after {@code target}. Doubling the step
     * before bisecting the bracket costs reads proportional to the distance rather than to the column, and
     * keeps them close enough together to share a decoded block. A search confined to a chunk window starts at
     * its low end without a cursor to carry, and bisects it.
     */
    private int firstAtLeast(BytesRef target, int from, int count, boolean carriedCursor) throws IOException {
        int lo = from;
        int hi = count;
        // NOTE: doubling only pays while the target is near `from`, which is so for a cursor carried across
        // ascending targets and not for a lone bound that can sit anywhere.
        if (carriedCursor) {
            long step = 1;
            hi = (int) Math.min(from + step, count);
            while (hi < count && valueAt(hi).compareTo(target) < 0) {
                lo = hi;
                step <<= 1;
                hi = (int) Math.min(from + step, count);
            }
        }
        while (lo < hi) {
            final int mid = (lo + hi) >>> 1;
            if (valueAt(mid).compareTo(target) < 0) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }

    /** A value of the wrong length cannot be the term, and cannot be shorter than the prefix. */
    protected static boolean matches(BytesRef value, BytesRef prefix, BytesRef exact) {
        if (exact != null) {
            return value.length == exact.length && value.bytesEquals(exact);
        }
        if (value.length < prefix.length) {
            return false;
        }
        return Arrays.equals(
            value.bytes,
            value.offset,
            value.offset + prefix.length,
            prefix.bytes,
            prefix.offset,
            prefix.offset + prefix.length
        );
    }

    /** A number kept a block at a time for every slot, such as an ordinal or a stored length. */
    protected interface SlotBlocks {
        /** Slots a block, a power of two. */
        int blockSize();

        long numValues();

        /** The numbers of block {@code index}; the buffer is reused and valid until the next call. */
        long[] block(long index) throws IOException;

        static SlotBlocks of(NumericColumnReader column) {
            return new SlotBlocks() {
                @Override
                public int blockSize() {
                    return column.blockSize();
                }

                @Override
                public long numValues() {
                    return column.numValues();
                }

                @Override
                public long[] block(long index) throws IOException {
                    return column.block(index);
                }
            };
        }
    }

    /**
     * The slots whose number lies in any of a few inclusive ranges, as bits, a block at a time. The block is compared
     * against each range in one vectorized pass.
     */
    protected static class SlotWindow {
        private final SlotBlocks blocks;
        /** Inclusive {@code [min, max]} pairs. */
        private final long[] ranges;
        private final int shift;
        private final int mask;
        private final FixedBitSet bits;
        private long loaded = -1;
        /** The last run of held slots {@link #runEnd} found, {@code [runStart, runStop)}. */
        private long runStart = -1;
        private long runStop = -1;

        protected SlotWindow(SlotBlocks blocks, long... ranges) {
            assert ranges.length % 2 == 0 : "ranges come in pairs";
            this.blocks = blocks;
            this.ranges = ranges;
            final int blockSize = blocks.blockSize();
            this.shift = Integer.numberOfTrailingZeros(blockSize);
            this.mask = blockSize - 1;
            this.bits = new FixedBitSet(blockSize);
        }

        /** Corrects the bits of the loaded block for numbers the ranges alone misjudge; {@code bits[i]} is {@code block[i]}. */
        protected void adjust(long[] block, int count, long[] bits) {}

        final boolean holds(long slot) throws IOException {
            load(slot >>> shift);
            return bits.get((int) (slot & mask));
        }

        /** The first slot in {@code [from, to)} the window holds, or {@code -1}. */
        final long next(long from, long to) throws IOException {
            final long end = Math.min(to, blocks.numValues());
            while (from < end) {
                final long window = from >>> shift;
                load(window);
                final int at = bits.nextSetBit((int) (from & mask));
                if (at != DocIdSetIterator.NO_MORE_DOCS) {
                    final long slot = (window << shift) + at;
                    return slot < end ? slot : -1;
                }
                from = (window + 1) << shift;
            }
            return -1;
        }

        /**
         * The first slot in {@code [from, to)} the window does not hold, or {@code to}. A run ends where it ends from
         * anywhere inside it, so the last run found is kept and asking again from inside it costs nothing.
         */
        final long runEnd(long from, long to) throws IOException {
            if (from >= runStart && from < runStop) {
                return Math.min(runStop, to);
            }
            final long end = Math.min(to, blocks.numValues());
            long at = from;
            while (at < end) {
                final long window = at >>> shift;
                load(window);
                final int clear = bits.nextClearBit((int) (at & mask));
                if (clear != DocIdSetIterator.NO_MORE_DOCS) {
                    at = Math.min((window << shift) + clear, end);
                    break;
                }
                at = (window + 1) << shift;
            }
            at = Math.min(at, end);
            if (at > from) {
                runStart = from;
                runStop = at;
            }
            return at;
        }

        /** Sets the bits of every held slot in {@code [from, to)} into {@code dest} at {@code slot - offset}. */
        final void into(long from, long to, FixedBitSet dest, long offset) throws IOException {
            while (from < to) {
                final long window = from >>> shift;
                load(window);
                final long windowStart = window << shift;
                final long upTo = Math.min(to, windowStart + mask + 1);
                FixedBitSet.orRange(bits, (int) (from - windowStart), dest, (int) (from - offset), (int) (upTo - from));
                from = upTo;
            }
        }

        private void load(long window) throws IOException {
            if (window == loaded) {
                return;
            }
            final long[] block = blocks.block(window);
            final long[] words = bits.getBits();
            Arrays.fill(words, 0L);
            for (int r = 0; r < ranges.length; r += 2) {
                ESVectorUtil.inRangeBitmask(block, ranges[r], ranges[r + 1], words);
            }
            final long first = window << shift;
            final int count = (int) Math.min(mask + 1L, blocks.numValues() - first);
            // The last block is short, and what its buffer holds past the end is left over from another.
            if (count <= mask) {
                bits.clear(count, mask + 1);
            }
            adjust(block, count, words);
            loaded = window;
        }
    }

    /** Sets the bit {@code slot - offset} in {@code dest} of every slot in {@code [from, to)} a filter holds. */
    protected interface SlotFill {
        void into(long from, long to, FixedBitSet dest, long offset) throws IOException;
    }

    /**
     * Collects documents from what a filter decides a stretch of slots at a time. A run of present documents holds a
     * contiguous stretch of slots however many each has, so the stretch is filled at once: on a column of one slot a
     * document the slot bits are the document bits, and otherwise they are filled into a scratch set and folded onto
     * the documents holding them through their slot counts. Held per iterator, since the scratch is.
     */
    protected final class SlotFold {
        /** Documents folded at a time, which bounds the scratch a stretch of slots is filled into. */
        private static final int DOCS_A_STRETCH = 1024;
        private FixedBitSet scratch = new FixedBitSet(0);

        /**
         * Sets the bit {@code doc - offset} of every document in {@code [presence.docID(), upTo)} holding a slot
         * {@code fill} holds, and leaves {@code presence} on its first document at or after {@code upTo}.
         */
        void collect(ColumnIterator presence, SlotFill fill, int upTo, FixedBitSet bitSet, int offset) throws IOException {
            int doc = presence.docID();
            while (doc < upTo) {
                int rank = presence.rank();
                final int runEnd = Math.min(presence.docIDRunEnd(), upTo);
                if (hasValueAddresses() == false) {
                    // A slot's bit is its document's: slot - (offset - (doc - rank)) = doc + (slot - rank) - offset.
                    fill.into(rank, rank + (runEnd - doc), bitSet, offset - (doc - (long) rank));
                } else {
                    for (int at = doc; at < runEnd;) {
                        final int stretchEnd = Math.min(runEnd, at + DOCS_A_STRETCH);
                        final int endRank = rank + (stretchEnd - at);
                        final long firstSlot = firstValueAddress(rank);
                        final long endSlot = firstValueAddress(endRank - 1) + valueCount(endRank - 1);
                        final int slots = (int) (endSlot - firstSlot);
                        if (slots > 0) {
                            if (scratch.length() < slots) {
                                scratch = new FixedBitSet(slots);
                            } else {
                                scratch.clear(0, slots);
                            }
                            fill.into(firstSlot, endSlot, scratch, firstSlot);
                            for (int r = rank; r < endRank; r++) {
                                final long count = valueCount(r);
                                if (count == 0) {
                                    continue;
                                }
                                final int first = (int) (firstValueAddress(r) - firstSlot);
                                final int held = scratch.nextSetBit(first);
                                if (held != DocIdSetIterator.NO_MORE_DOCS && held < first + count) {
                                    bitSet.set(at + (r - rank) - offset);
                                }
                            }
                        }
                        rank = endRank;
                        at = stretchEnd;
                    }
                }
                doc = presence.advance(runEnd);
            }
        }
    }

    /** Documents, positioned with the current document's slots. */
    protected abstract static class Slots extends DocIdSetIterator {
        /** The current document's first slot. */
        abstract long firstSlot() throws IOException;

        /** How many slots the current document has. */
        abstract long slotCount() throws IOException;
    }

    /**
     * The documents holding a value: one with a slot that is not null. On a column of one slot a document these are the
     * documents holding exactly one value.
     */
    public DocIdSetIterator documentsWithValue() throws IOException {
        return meta.hasNullSlots() ? slotsHeld(nonNullSlots()) : iterator();
    }

    /** The slots that are not null, on a column that has null slots. */
    protected abstract SlotWindow nonNullSlots();

    /** The documents holding a slot {@code window} holds. */
    protected final Slots slotsHeld(SlotWindow window) throws IOException {
        return slotsHeld(window, iterator());
    }

    /** As {@link #slotsHeld(SlotWindow)}, among the documents {@code presence} walks, which may leave some out. */
    protected final Slots slotsHeld(SlotWindow window, ColumnIterator presence) throws IOException {
        if (hasValueAddresses() == false) {
            // One slot a document, the document's rank. Within a run of present documents the slot advances with
            // the document, so a stretch of the window maps onto a stretch of documents by a constant offset; a
            // dense column is one run.
            return new Slots() {
                private int doc = -1;

                @Override
                long firstSlot() {
                    return presence.rank();
                }

                @Override
                long slotCount() {
                    return 1;
                }

                @Override
                public int docID() {
                    return doc;
                }

                @Override
                public int nextDoc() throws IOException {
                    return advance(doc + 1);
                }

                @Override
                public int advance(int target) throws IOException {
                    int at = presence.docID() < target ? presence.advance(target) : presence.docID();
                    while (at != NO_MORE_DOCS) {
                        final long rank = presence.rank();
                        final int runEnd = presence.docIDRunEnd();
                        final long slot = window.next(rank, rank + (runEnd - at));
                        if (slot >= 0) {
                            final int found = at + (int) (slot - rank);
                            return doc = found == at ? at : presence.advance(found);
                        }
                        at = presence.advance(runEnd);
                    }
                    return doc = NO_MORE_DOCS;
                }

                @Override
                public int docIDRunEnd() throws IOException {
                    final long rank = presence.rank();
                    final int runEnd = presence.docIDRunEnd();
                    return doc + (int) (window.runEnd(rank, rank + (runEnd - doc)) - rank);
                }

                @Override
                public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
                    if (doc >= upTo) {
                        return;
                    }
                    int at = doc;
                    while (at < upTo) {
                        final long rank = presence.rank();
                        final int runEnd = Math.min(presence.docIDRunEnd(), upTo);
                        // A slot's bit is its document's: slot - (offset - (at - rank)) = at + (slot - rank) - offset.
                        window.into(rank, rank + (runEnd - at), bitSet, offset - (at - (int) rank));
                        at = presence.advance(runEnd);
                    }
                    advance(upTo);
                }

                @Override
                public long cost() {
                    return presence.cost();
                }
            };
        }
        return new Slots() {
            private long first;
            private long count;

            @Override
            long firstSlot() {
                return first;
            }

            @Override
            long slotCount() {
                return count;
            }

            @Override
            public int docID() {
                return presence.docID();
            }

            @Override
            public int nextDoc() throws IOException {
                return advance(presence.docID() + 1);
            }

            private final SlotFold fold = new SlotFold();

            @Override
            public int advance(int target) throws IOException {
                // A run of present documents holds a contiguous stretch of slots, so the next held slot is found
                // across the stretch at once and walked back to the document holding it through the slot counts.
                int at = presence.docID() < target ? presence.advance(target) : presence.docID();
                while (at != NO_MORE_DOCS) {
                    final int rank = presence.rank();
                    final int runEnd = presence.docIDRunEnd();
                    final int endRank = rank + (runEnd - at);
                    final long held = window.next(firstValueAddress(rank), firstValueAddress(endRank - 1) + valueCount(endRank - 1));
                    if (held >= 0) {
                        int r = rank;
                        while (firstValueAddress(r) + valueCount(r) <= held) {
                            r++;
                        }
                        first = firstValueAddress(r);
                        count = valueCount(r);
                        final int found = at + (r - rank);
                        return found == at ? at : presence.advance(found);
                    }
                    at = presence.advance(runEnd);
                }
                return NO_MORE_DOCS;
            }

            @Override
            public int docIDRunEnd() throws IOException {
                // The documents from this one on that each hold a held slot, within its run of present documents.
                final int doc = presence.docID();
                final int rank = presence.rank();
                final int runEnd = presence.docIDRunEnd();
                int end = doc + 1;
                while (end < runEnd) {
                    final int r = rank + (end - doc);
                    final long from = firstValueAddress(r);
                    final long slots = valueCount(r);
                    if (slots == 0 || window.next(from, from + slots) < 0) {
                        break;
                    }
                    end++;
                }
                return end;
            }

            @Override
            public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
                if (presence.docID() >= upTo) {
                    return;
                }
                fold.collect(presence, window::into, upTo, bitSet, offset);
                advance(upTo);
            }

            @Override
            public long cost() {
                return presence.cost();
            }
        };
    }

    /**
     * The documents holding a contiguous range of ranks. A dense column ranks its documents by document id,
     * so the range is the answer. A sparse one drives its presence iterator instead of walking to each rank
     * in turn: the iterator skips, and a document is confirmed by testing its rank against the range, which
     * keeps the work a search does proportional to the documents it is asked about rather than to the
     * column.
     */
    private DocIdSetIterator documents(RankRange ranks) throws IOException {
        if (ranks.isEmpty()) {
            return DocIdSetIterator.empty();
        }
        if (meta.iterator().isDense()) {
            // Ranked by document id, so the range is already the documents.
            return DocIdSetIterator.range(ranks.from(), ranks.to());
        }
        final int firstRank = ranks.from();
        final int endRank = ranks.to();
        final ColumnIterator presence = iterator();
        return TwoPhaseIterator.asDocIdSetIterator(new TwoPhaseIterator(presence) {
            @Override
            public boolean matches() {
                final int rank = presence.rank();
                return rank >= firstRank && rank < endRank;
            }

            @Override
            public float matchCost() {
                return 1f;
            }

            @Override
            public int docIDRunEnd() throws IOException {
                // Asked of any document the approximation is on, matching or not: one outside the range starts no run.
                final int doc = presence.docID();
                final int rank = presence.rank();
                if (rank < firstRank || rank >= endRank) {
                    return doc;
                }
                // Present documents in a run take consecutive ranks, and the range holds them up to its end.
                return Math.min(presence.docIDRunEnd(), doc + (endRank - rank));
            }

            @Override
            public void intoBitSet(int upTo, FixedBitSet bitSet, int offset) throws IOException {
                int doc = presence.docID();
                while (doc < upTo) {
                    final int rank = presence.rank();
                    if (rank >= endRank) {
                        break;
                    }
                    final int runEnd = Math.min(presence.docIDRunEnd(), upTo);
                    final int from = Math.max(rank, firstRank);
                    final int to = Math.min(rank + (runEnd - doc), endRank);
                    if (from < to) {
                        bitSet.set(doc + (from - rank) - offset, doc + (to - rank) - offset);
                    }
                    doc = presence.advance(runEnd);
                }
                if (presence.docID() < upTo) {
                    presence.advance(upTo);
                }
            }

        });
    }

    /**
     * The documents holding any of several ascending, disjoint ranges of ranks. As with a single range, a dense
     * column's ranks are its documents, so the runs are walked directly; a sparse one drives its presence
     * iterator and tests each rank against the run it has reached, which only ever moves forward.
     */
    private DocIdSetIterator documents(List<RankRange> ranges) throws IOException {
        if (ranges.isEmpty()) {
            return DocIdSetIterator.empty();
        }
        if (ranges.size() == 1) {
            return documents(ranges.getFirst());
        }
        if (meta.iterator().isDense()) {
            return new RankRangesIterator(ranges);
        }
        final ColumnIterator presence = iterator();
        return TwoPhaseIterator.asDocIdSetIterator(new TwoPhaseIterator(presence) {
            private int run;

            @Override
            public boolean matches() {
                final int rank = presence.rank();
                while (run < ranges.size() && ranges.get(run).to() <= rank) {
                    run++;
                }
                return run < ranges.size() && rank >= ranges.get(run).from();
            }

            @Override
            public float matchCost() {
                return 1f;
            }
        });
    }

    /** The documents of a dense column covered by ascending, disjoint rank ranges, where a rank is a document id. */
    private static final class RankRangesIterator extends DocIdSetIterator {
        private final List<RankRange> ranges;
        private final long cost;
        private int run;
        private int doc = -1;

        RankRangesIterator(List<RankRange> ranges) {
            this.ranges = ranges;
            long total = 0;
            for (RankRange range : ranges) {
                total += range.to() - range.from();
            }
            this.cost = total;
        }

        @Override
        public int docID() {
            return doc;
        }

        @Override
        public int nextDoc() {
            return advance(doc + 1);
        }

        @Override
        public int advance(int target) {
            while (run < ranges.size() && ranges.get(run).to() <= target) {
                run++;
            }
            if (run == ranges.size()) {
                return doc = NO_MORE_DOCS;
            }
            return doc = Math.max(target, ranges.get(run).from());
        }

        @Override
        public long cost() {
            return cost;
        }
    }

    /**
     * Resolves the requested documents to their ranks, {@link ColumnIterator#NO_RANK} for a document with no value,
     * and records whether the page holds one in {@link #pageHasAbsent}. Answers false when any document has no
     * value, for a caller that needs one a document.
     */
    protected boolean ranksOfAll(int[] docs, int offset, int count) throws IOException {
        if (count == 0) {
            return true;
        }
        // Pages arrive in document order, so one iterator serves all of them and carries its position from
        // one to the next. Resolving ranks leaves it somewhere inside the page it was given, so a page that
        // does not start beyond the last one asks for a fresh iterator.
        if (pageIterator == null || docs[offset] <= pageIteratorThrough) {
            pageIterator = iterator();
        }
        pageIteratorThrough = docs[offset + count - 1];
        pageIterator.ranks(docs, offset, count, pageRanks);
        pageHasAbsent = false;
        for (int i = 0; i < count; i++) {
            if (pageRanks[i] == ColumnIterator.NO_RANK) {
                pageHasAbsent = true;
                return false;
            }
        }
        return true;
    }

    /**
     * Fills {@code ordinals} with the column ordinal of each requested rank, resolving no bytes. An ordinal
     * from {@link StringColumnMetadata.Dictionary#FIRST_TERM_ORDINAL} up to the escape marker names a
     * dictionary entry and is stable for the whole column, which lets a consumer accumulate into a dense
     * array rather than a hash; the escape marker says the value is in the exception stream and has to be
     * resolved with {@link DictionaryStringColumnReader#resolveEscape}.
     *
     * @return false when the column has no dictionary, so there are no ordinals to serve
     */
    public boolean readOrdinals(int[] docs, int offset, int count, int[] ordinals) throws IOException {
        return false;
    }

    /** The rank a document takes, so a consumer holding ordinals can reach an escaped value's address. */
    public void ranks(int[] docs, int offset, int count, int[] ranks) throws IOException {
        iterator().ranks(docs, offset, count, ranks);
    }

    /**
     * A page of values, for a consumer grouping or aggregating over them.
     *
     * <p>A dictionary column hands back ordinals where that is worth it: the page's distinct values are
     * resolved once each into a dictionary of its own, and every document becomes an index into it. The
     * consumer then compares ints and resolves a value once per distinct value rather than once per row.
     *
     * <p>Where a page repeats little - most of it escaped, or nearly every document differs - the ordinal
     * form is as long as the page and saves nothing, so the values are handed over directly. A column with
     * no dictionary always hands over values.
     *
     * @return false when the page cannot be served this way and the caller should read the documents one at
     *         a time; true when {@code sink} was called exactly once
     */
    public boolean readBlock(int[] docs, int offset, int count, StringBlockSink sink) throws IOException {
        return readBlock(docs, offset, count, sink, PageBudget.UNLIMITED);
    }

    /**
     * As above, charging {@code budget} before the page's storage grows. The storage is reused between pages
     * and only grows, so a page no larger than one already served is charged nothing.
     */
    public boolean readBlock(int[] docs, int offset, int count, StringBlockSink sink, PageBudget budget) throws IOException {
        assert budgetBound == false || this.budget == budget
            : "a reader's page storage outlives the call that grew it, so it answers to one budget for its life";
        this.budgetBound = true;
        this.budget = budget;
        if (count == 0) {
            appendGathered(sink, 0, null, 0);
            return true;
        }
        growPageDocs(count);
        // A document with no value arrives holding none.
        ranksOfAll(docs, offset, count);
        return appendPage(count, sink);
    }

    /**
     * For each of {@code docs[offset..offset+count)}, in ascending order: how many non-null values the document holds,
     * capped at two, into {@code counts}, and where it holds exactly one, that value's length in bytes into
     * {@code lengths}. The documents are resolved a page at a time and no value is decoded where the column keeps its
     * lengths apart.
     *
     * @return whether every document of the page is known to hold exactly one value, so that every entry of {@code counts}
     *         is one and {@code lengths[0..count)} is complete. A caller that gets true can hand {@code lengths} on as it is.
     *         This is a one-way guarantee: false means only that this was not established, not that the page holds a
     *         document with no value or several. A column that is not {@link #pageable()}, say because some other document
     *         holds several values or a null slot, answers false for a page of single-valued documents too. A caller that
     *         gets false reads {@code counts} to tell the documents apart.
     */
    public boolean readByteLengths(int[] docs, int offset, int count, int[] counts, int[] lengths, PageBudget budget) throws IOException {
        assert budgetBound == false || this.budget == budget
            : "a reader's page storage outlives the call that grew it, so it answers to one budget for its life";
        this.budgetBound = true;
        this.budget = budget;
        if (count == 0) {
            return true;
        }
        growPageDocs(count);
        ranksOfAll(docs, offset, count);
        if (pageable()) {
            byteLengthsOfPageRanks(count, counts, lengths);
            return pageHasAbsent == false;
        }
        for (int i = 0; i < count; i++) {
            final int rank = pageRanks[i];
            if (rank == ColumnIterator.NO_RANK) {
                counts[i] = 0;
            } else {
                final long first = firstValueAddress(rank);
                final long slots = valueCount(rank);
                int found = 0;
                for (long s = 0; s < slots && found < 2; s++) {
                    if (isNullSlot(first + s) == false && found++ == 0) {
                        lengths[i] = byteLengthAt(first + s);
                    }
                }
                counts[i] = found;
            }
        }
        return false;
    }

    /**
     * For a {@link #pageable} column, one value a document with none null: marks each of the page's documents holding
     * a value in {@code counts}, a document with none as zero, and writes the length of each of those values to
     * {@code lengths}. A rank is its own value address here, and {@link #pageRanks} holds them.
     *
     * <p>A layout that can read many lengths at once overrides this.
     */
    protected void byteLengthsOfPageRanks(int count, int[] counts, int[] lengths) throws IOException {
        assert pageable() : "a rank is a value address only in a pageable column";
        for (int i = 0; i < count; i++) {
            final int rank = pageRanks[i];
            if (rank == ColumnIterator.NO_RANK) {
                counts[i] = 0;
            } else {
                counts[i] = 1;
                lengths[i] = byteLengthAt(rank);
            }
        }
    }

    /** Hands the sink the first {@code count} of {@link #pageValues}, for a page that was gathered before it proved to be values. */
    protected final void appendGathered(StringBlockSink sink, int count, int[] counts, int docCount) throws IOException {
        try (StringBlockSink.Values out = sink.values(count, counts, docCount)) {
            for (int i = 0; i < count; i++) {
                out.append(pageValues[i]);
            }
            out.finish();
        }
    }

    /** Hands {@code count} resolved ranks to the sink, in whichever form the column's values take. */
    protected abstract boolean appendPage(int count, StringBlockSink sink) throws IOException;

    /**
     * Opens a page's dictionary for at most {@code slots} entries found by their bytes, which is what
     * {@link #pageSlotFor} then finds them by.
     */
    protected void startPageSlots(int slots) {
        int capacity = 16;
        while (capacity < slots * 2) {
            capacity <<= 1;
        }
        if (slotByHash.length < capacity) {
            charge(2L * (capacity - slotByHash.length) * Integer.BYTES);
            slotByHash = new int[capacity];
            slotStamp = new int[capacity];
            slotGeneration = 0;
        }
        if (++slotGeneration == Integer.MAX_VALUE) {
            Arrays.fill(slotStamp, 0);
            slotGeneration = 1;
        }
        slotMask = capacity - 1;
    }

    /**
     * The slot holding {@code value}: one the page already has when it holds those bytes, and {@code next}
     * otherwise, the value having been appended there. A caller advances its own count when what it gets
     * back is the slot it offered.
     *
     * <p>An ordinal names a value, so a page hands back one slot a value however many documents carry it.
     * Coalescing only what arrives together is not enough for that: a value can return to a page after
     * another one, and stored twice it is two addresses that say nothing about the bytes being the same.
     */
    protected int pageSlotFor(BytesRef value, int next) {
        int i = value.hashCode() & slotMask;
        while (slotStamp[i] == slotGeneration) {
            final int slot = slotByHash[i];
            if (pageSlotHolds(slot, value)) {
                return slot;
            }
            i = (i + 1) & slotMask;
        }
        slotStamp[i] = slotGeneration;
        slotByHash[i] = next;
        appendToPage(next, value);
        return next;
    }

    /** Whether the bytes a slot already holds are {@code value}'s. */
    protected boolean pageSlotHolds(int slot, BytesRef value) {
        return pageLengths[slot] == value.length
            && Arrays.equals(
                pageBytes,
                pageStarts[slot],
                pageStarts[slot] + value.length,
                value.bytes,
                value.offset,
                value.offset + value.length
            );
    }

    /** Copies a value into the page's own bytes, so the reader's buffer can be reused for the next one. */
    protected void appendToPage(int slot, BytesRef value) {
        final int needed = pageBytesLength + value.length;
        if (pageBytes.length < needed) {
            // Sized first and charged second, so a budget with no room refuses before the array is replaced.
            final int grown = ArrayUtil.oversize(needed, Byte.BYTES);
            charge((long) grown - pageBytes.length);
            pageBytes = ArrayUtil.growExact(pageBytes, grown);
        }
        System.arraycopy(value.bytes, value.offset, pageBytes, pageBytesLength, value.length);
        pageStarts[slot] = pageBytesLength;
        pageLengths[slot] = value.length;
        pageBytesLength += value.length;
    }

    /** Points {@code into} at the page's bytes, once they have stopped moving. */
    protected void point(BytesRef[] into, int count) {
        for (int i = 0; i < count; i++) {
            into[i].bytes = pageBytes;
            into[i].offset = pageStarts[i];
            into[i].length = pageLengths[i];
        }
    }

    /** Room for a page covering {@code docCount} documents, whatever they turn out to hold. */
    protected void growPageDocs(int docCount) {
        if (pageRanks.length < docCount) {
            charge(2L * (docCount - pageRanks.length) * Integer.BYTES);
            pageRanks = new int[docCount];
            pageValueCounts = new int[docCount];
        }
    }

    /**
     * Room for {@code valueCount} values. Separate from the documents because a page of multi-valued documents holds
     * more values than documents, and a page whose documents are all null holds fewer.
     */
    protected void growPageValues(int valueCount) {
        if (pageOrdinals.length >= valueCount) {
            return;
        }
        final int more = valueCount - pageOrdinals.length;
        charge((long) more * (3L * Integer.BYTES + Long.BYTES + 2L * BYTES_REF_BYTES));
        pageOrdinals = new int[valueCount];
        pageValueAddresses = new long[valueCount];
        pageStarts = new int[valueCount];
        pageLengths = new int[valueCount];
        pageValues = new BytesRef[valueCount];
        pageDictionary = new BytesRef[valueCount];
        for (int i = 0; i < valueCount; i++) {
            pageValues[i] = new BytesRef();
            pageDictionary[i] = new BytesRef();
        }
    }

    /** Values behind one offset in the byte stream. */
    public int blockSize() {
        return blockSize;
    }

    /** Total number of slots across all documents, null slots included. */
    public long numValues() {
        return meta.numValues();
    }

    /** How many documents have at least one slot. */
    public int numDocsWithField() {
        return meta.numDocsWithField();
    }

    /** How many of the column's slots are null, which a merge sums instead of counting again. */
    public long numNullSlots() {
        return meta.numNullSlots();
    }

}
