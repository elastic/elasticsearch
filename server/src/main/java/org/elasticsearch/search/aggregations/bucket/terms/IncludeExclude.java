/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.search.aggregations.bucket.terms;

import com.carrotsearch.hppc.BitMixer;

import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.LongBitSet;
import org.apache.lucene.util.NumericUtils;
import org.apache.lucene.util.RamUsageEstimator;
import org.apache.lucene.util.StringHelper;
import org.apache.lucene.util.automaton.Automata;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.apache.lucene.util.automaton.CompiledAutomaton;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.RegExp;
import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;
import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.lucene.search.cost.AutomatonQueryCostEstimator;
import org.elasticsearch.lucene.util.automaton.CircuitBreakingOperations;
import org.elasticsearch.lucene.util.automaton.CircuitBreakingRegExp;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.aggregations.support.AggregationContext;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContentFragment;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentParser;

import java.io.IOException;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.function.LongConsumer;
import java.util.function.Supplier;

/**
 * Defines the include/exclude regular expression filtering for string terms aggregation. In this filtering logic,
 * exclusion has precedence, where the {@code include} is evaluated first and then the {@code exclude}.
 */
public class IncludeExclude implements Writeable, ToXContentFragment {
    public static final ParseField INCLUDE_FIELD = new ParseField("include");
    public static final ParseField EXCLUDE_FIELD = new ParseField("exclude");
    public static final ParseField PARTITION_FIELD = new ParseField("partition");
    public static final ParseField NUM_PARTITIONS_FIELD = new ParseField("num_partitions");
    // Needed to add this seed for a deterministic term hashing policy
    // otherwise tests fail to get expected results and worse, shards
    // can disagree on which terms hash to the required partition.
    private static final int HASH_PARTITIONING_SEED = 31;

    // for parsing purposes only
    // TODO: move all aggs to the same package so that this stuff could be pkg-private
    public static IncludeExclude merge(IncludeExclude include, IncludeExclude exclude) {
        if (include == null) {
            return exclude;
        }
        if (exclude == null) {
            return include;
        }
        if (include.isPartitionBased()) {
            throw new IllegalArgumentException("Cannot specify any excludes when using a partition-based include");
        }

        return new IncludeExclude(include.include, exclude.exclude, include.includeValues, exclude.excludeValues);
    }

    public static IncludeExclude parseInclude(XContentParser parser) throws IOException {
        XContentParser.Token token = parser.currentToken();
        if (token == XContentParser.Token.VALUE_STRING) {
            return new IncludeExclude(parser.text(), null, null, null);
        } else if (token == XContentParser.Token.START_ARRAY) {
            return new IncludeExclude(null, null, new TreeSet<>(parseArrayToSet(parser)), null);
        } else if (token == XContentParser.Token.START_OBJECT) {
            String currentFieldName = null;
            Integer partition = null, numPartitions = null;
            while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
                if (token == XContentParser.Token.FIELD_NAME) {
                    currentFieldName = parser.currentName();
                } else if (NUM_PARTITIONS_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    numPartitions = parser.intValue();
                } else if (PARTITION_FIELD.match(currentFieldName, parser.getDeprecationHandler())) {
                    partition = parser.intValue();
                } else {
                    throw new ElasticsearchParseException("Unknown parameter in Include/Exclude clause: " + currentFieldName);
                }
            }
            if (partition == null) {
                throw new IllegalArgumentException(
                    "Missing [" + PARTITION_FIELD.getPreferredName() + "] parameter for partition-based include"
                );
            }
            if (numPartitions == null) {
                throw new IllegalArgumentException(
                    "Missing [" + NUM_PARTITIONS_FIELD.getPreferredName() + "] parameter for partition-based include"
                );
            }
            return new IncludeExclude(partition, numPartitions);
        } else {
            throw new IllegalArgumentException("Unrecognized token for an include [" + token + "]");
        }
    }

    public static IncludeExclude parseExclude(XContentParser parser) throws IOException {
        XContentParser.Token token = parser.currentToken();
        if (token == XContentParser.Token.VALUE_STRING) {
            return new IncludeExclude(null, parser.text(), null, null);
        } else if (token == XContentParser.Token.START_ARRAY) {
            return new IncludeExclude(null, null, null, new TreeSet<>(parseArrayToSet(parser)));
        } else {
            throw new IllegalArgumentException("Unrecognized token for an exclude [" + token + "]");
        }
    }

    public abstract static class Filter {}

    // The includeValue and excludeValue ByteRefs which are the result of the parsing
    // process are converted into a LongFilter when used on numeric fields
    // in the index.
    public abstract static class LongFilter extends Filter {
        public abstract boolean accept(long value);

    }

    public class PartitionedLongFilter extends LongFilter {
        @Override
        public boolean accept(long value) {
            // hash the value to keep even distributions
            final long hashCode = BitMixer.mix64(value);
            return Math.floorMod(hashCode, incNumPartitions) == incZeroBasedPartition;
        }
    }

    public static class SetBackedLongFilter extends LongFilter {
        // Autoboxing long could cause allocations when doing Set.contains, so
        // this alternative to java.lang.Long is not final so that a preallocated instance
        // can be used in accept (note that none of this is threadsafe!)
        private static class Long {
            private long value;

            private Long(long value) {
                this.value = value;
            }

            @Override
            public boolean equals(Object o) {
                if (this == o) return true;
                if (o == null || getClass() != o.getClass()) return false;
                Long that = (Long) o;
                return value == that.value;
            }

            @Override
            public int hashCode() {
                return java.lang.Long.hashCode(value);
            }
        }

        private Set<Long> valids;
        private Set<Long> invalids;

        private final Long spare = new Long(0);

        private SetBackedLongFilter(int numValids, int numInvalids) {
            if (numValids > 0) {
                valids = Sets.newHashSetWithExpectedSize(numValids);
            }
            if (numInvalids > 0) {
                invalids = Sets.newHashSetWithExpectedSize(numInvalids);
            }
        }

        @Override
        public boolean accept(long value) {
            spare.value = value;
            return (valids == null || valids.contains(spare)) && (invalids == null || invalids.contains(spare) == false);
        }

        private void addAccept(long val) {
            valids.add(new Long(val));
        }

        private void addReject(long val) {
            invalids.add(new Long(val));
        }
    }

    // Only used for the 'map' execution mode (ie. scripts)
    public abstract static class StringFilter extends Filter implements Accountable {
        public abstract boolean accept(BytesRef value);
    }

    class PartitionedStringFilter extends StringFilter {
        @Override
        public boolean accept(BytesRef value) {
            return Math.floorMod(StringHelper.murmurhash3_x86_32(value, HASH_PARTITIONING_SEED), incNumPartitions) == incZeroBasedPartition;
        }

        @Override
        public long ramBytesUsed() {
            return 0;
        }
    }

    class SetAndRegexStringFilter extends StringFilter {

        private final ByteRunAutomaton runAutomaton;
        private final Set<BytesRef> valids;
        private final Set<BytesRef> invalids;

        private SetAndRegexStringFilter(DocValueFormat format, int maxRegexLength, CircuitBreaker breaker) {
            Automaton automaton = toAutomaton(maxRegexLength, breaker);
            this.runAutomaton = automaton == null ? null : reserving(automaton, breaker, () -> new ByteRunAutomaton(automaton));
            this.valids = parseForDocValues(includeValues, format);
            this.invalids = parseForDocValues(excludeValues, format);
        }

        /**
         * Returns whether the given value is accepted based on the {@code includeValues} &amp; {@code excludeValues}
         * sets, as well as the {@code include} &amp; {@code exclude} patterns.
         */
        @Override
        public boolean accept(BytesRef value) {
            if (valids != null && valids.contains(value) == false) {
                return false;
            }

            if (runAutomaton != null && runAutomaton.run(value.bytes, value.offset, value.length) == false) {
                return false;
            }

            return invalids == null || invalids.contains(value) == false;
        }

        /** The compiled pattern, kept for the request's lifetime; the value sets are the request's own. */
        @Override
        public long ramBytesUsed() {
            return runAutomaton == null ? 0 : runAutomaton.ramBytesUsed();
        }
    }

    /**
     * The breaker label for the accepted global ordinals an aggregator keeps, one bit per distinct value of the field. See
     * {@link #convertToOrdinalsFilter(DocValueFormat, AggregationContext)}.
     */
    public static final String ACCEPTED_ORDINALS_LABEL = "terms-include-exclude";

    private static final long LONG_BIT_SET_SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(LongBitSet.class);

    /** What {@code new LongBitSet(numBits)} takes on the heap, known before it is allocated. */
    private static long longBitSetBytes(long numBits) {
        return LONG_BIT_SET_SHALLOW_SIZE + RamUsageEstimator.alignObjectSize(
            (long) RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + (long) Long.BYTES * LongBitSet.bits2words(numBits)
        );
    }

    public abstract static class OrdinalsFilter extends Filter {
        private final LongConsumer chargeRetained;

        private OrdinalsFilter(LongConsumer chargeRetained) {
            this.chargeRetained = chargeRetained;
        }

        /** A set of one bit per global ordinal for the caller to keep, charged before it is allocated. */
        final LongBitSet newRetainedBitSet(long numBits) {
            chargeRetained.accept(longBitSetBytes(numBits));
            return new LongBitSet(numBits);
        }

        public abstract LongBitSet acceptedGlobalOrdinals(SortedSetDocValues globalOrdinals) throws IOException;
    }

    class PartitionedOrdinalsFilter extends OrdinalsFilter {

        private PartitionedOrdinalsFilter(LongConsumer chargeRetained) {
            super(chargeRetained);
        }

        @Override
        public LongBitSet acceptedGlobalOrdinals(SortedSetDocValues globalOrdinals) throws IOException {
            final long numOrds = globalOrdinals.getValueCount();
            final LongBitSet acceptedGlobalOrdinals = newRetainedBitSet(numOrds);
            final TermsEnum termEnum = globalOrdinals.termsEnum();

            BytesRef term = termEnum.next();
            while (term != null) {
                if (Math.floorMod(
                    StringHelper.murmurhash3_x86_32(term, HASH_PARTITIONING_SEED),
                    incNumPartitions
                ) == incZeroBasedPartition) {
                    acceptedGlobalOrdinals.set(termEnum.ord());
                }
                term = termEnum.next();
            }
            return acceptedGlobalOrdinals;
        }
    }

    class SetAndRegexOrdinalsFilter extends OrdinalsFilter {

        private final CompiledAutomaton compiled;
        private final SortedSet<BytesRef> valids;
        private final SortedSet<BytesRef> invalids;
        private final CircuitBreaker breaker;

        /**
         * The two accounting arguments cover memory with different lifetimes, though both end up on the request breaker:
         * <ul>
         * <li>{@code breaker} holds what is garbage before the build returns: the regex compilation steps here, and the second bit set
         *     that {@link #acceptedGlobalOrdinals} ANDs with the value list's. Each one is released in a {@code finally} by the
         *     code that made it.
         * <li>{@code chargeRetained} is charged with the bit set {@link #acceptedGlobalOrdinals} returns, which the aggregator keeps
         *     after the filter is gone; with {@link #convertToOrdinalsFilter(DocValueFormat, AggregationContext)} the search context
         *     releases it when it closes.
         * </ul>
         */
        private SetAndRegexOrdinalsFilter(DocValueFormat format, int maxRegexLength, CircuitBreaker breaker, LongConsumer chargeRetained) {
            super(chargeRetained);
            this.breaker = breaker;
            Automaton automaton = toAutomaton(maxRegexLength, breaker);
            this.compiled = automaton == null ? null : reserving(automaton, breaker, () -> new CompiledAutomaton(automaton));
            this.valids = parseForDocValues(includeValues, format);
            this.invalids = parseForDocValues(excludeValues, format);
        }

        /**
         * Computes which global ordinals are accepted by this IncludeExclude instance, based on the combination of
         * the {@code includeValues} &amp; {@code excludeValues} sets, as well as the {@code include} &amp;
         * {@code exclude} patterns.
         */
        @Override
        public LongBitSet acceptedGlobalOrdinals(SortedSetDocValues globalOrdinals) throws IOException {
            final long valueCount = globalOrdinals.getValueCount();
            LongBitSet acceptedGlobalOrdinals = null;
            if (valids != null) {
                acceptedGlobalOrdinals = newRetainedBitSet(valueCount);
                for (BytesRef term : valids) {
                    long ord = globalOrdinals.lookupTerm(term);
                    if (ord >= 0) {
                        acceptedGlobalOrdinals.set(ord);
                    }
                }
            }

            if (compiled != null) {
                if (acceptedGlobalOrdinals == null) {
                    acceptedGlobalOrdinals = newRetainedBitSet(valueCount);
                    setAutomatonOrdinals(globalOrdinals, acceptedGlobalOrdinals);
                } else {
                    // Live together with the value list's set until the AND, then garbage.
                    long bytes = longBitSetBytes(valueCount);
                    breaker.addEstimateBytesAndMaybeBreak(bytes, ACCEPTED_ORDINALS_LABEL);
                    try {
                        LongBitSet automatonGlobalOrdinals = new LongBitSet(valueCount);
                        setAutomatonOrdinals(globalOrdinals, automatonGlobalOrdinals);
                        acceptedGlobalOrdinals.and(automatonGlobalOrdinals);
                    } finally {
                        breaker.addWithoutBreaking(-bytes, ACCEPTED_ORDINALS_LABEL);
                    }
                }
            }

            if (acceptedGlobalOrdinals == null) {
                acceptedGlobalOrdinals = newRetainedBitSet(valueCount);
                if (acceptedGlobalOrdinals.length() > 0) {
                    // default to all terms being acceptable
                    acceptedGlobalOrdinals.set(0, acceptedGlobalOrdinals.length());
                }
            }

            if (invalids != null) {
                for (BytesRef term : invalids) {
                    long ord = globalOrdinals.lookupTerm(term);
                    if (ord >= 0) {
                        acceptedGlobalOrdinals.clear(ord);
                    }
                }
            }
            return acceptedGlobalOrdinals;
        }

        private void setAutomatonOrdinals(SortedSetDocValues globalOrdinals, LongBitSet bits) throws IOException {
            Terms globalTerms = new DocValuesTerms(globalOrdinals);
            // TODO: specialize based on compiled.type: for ALL and prefixes (sinkState >= 0 ) we can avoid i/o and just set bits.
            TermsEnum globalTermsEnum = compiled.getTermsEnum(globalTerms);
            for (BytesRef term = globalTermsEnum.next(); term != null; term = globalTermsEnum.next()) {
                bits.set(globalTermsEnum.ord());
            }
        }
    }

    /**
     * Kept as source text and compiled only in {@link #toAutomaton(int, CircuitBreaker)}: parsing happens on the coordinator's HTTP thread
     * and on every data node's transport thread, and a deep pattern can overflow the stack in Lucene's parser, so it must
     * not run before the length check.
     */
    private final String include, exclude;
    private final SortedSet<BytesRef> includeValues, excludeValues;
    private final int incZeroBasedPartition;
    private final int incNumPartitions;

    /**
     * @param include   The regular expression pattern for the terms to be included
     * @param exclude   The regular expression pattern for the terms to be excluded
     */
    public IncludeExclude(
        @Nullable String include,
        @Nullable String exclude,
        @Nullable SortedSet<BytesRef> includeValues,
        @Nullable SortedSet<BytesRef> excludeValues
    ) {
        if (include == null && exclude == null && includeValues == null && excludeValues == null) {
            throw new IllegalArgumentException();
        }
        if (include != null && includeValues != null) {
            throw new IllegalArgumentException();
        }
        if (exclude != null && excludeValues != null) {
            throw new IllegalArgumentException();
        }
        this.include = include;
        this.exclude = exclude;
        this.includeValues = includeValues;
        this.excludeValues = excludeValues;
        this.incZeroBasedPartition = 0;
        this.incNumPartitions = 0;
    }

    public IncludeExclude(int partition, int numPartitions) {
        if (partition < 0 || partition >= numPartitions) {
            throw new IllegalArgumentException("Partition must be >=0 and < numPartition which is " + numPartitions);
        }
        this.incZeroBasedPartition = partition;
        this.incNumPartitions = numPartitions;
        this.include = null;
        this.exclude = null;
        this.includeValues = null;
        this.excludeValues = null;

    }

    /**
     * Read from a stream.
     */
    public IncludeExclude(StreamInput in) throws IOException {
        if (in.readBoolean()) {
            include = in.readOptionalString();
            exclude = in.readOptionalString();
        } else {
            include = null;
            exclude = null;
        }
        if (in.readBoolean()) {
            int size = in.readVInt();
            includeValues = new TreeSet<>();
            for (int i = 0; i < size; i++) {
                includeValues.add(in.readBytesRef());
            }
        } else {
            includeValues = null;
        }
        if (in.readBoolean()) {
            int size = in.readVInt();
            excludeValues = new TreeSet<>();
            for (int i = 0; i < size; i++) {
                excludeValues.add(in.readBytesRef());
            }
        } else {
            excludeValues = null;
        }
        incNumPartitions = in.readVInt();
        incZeroBasedPartition = in.readVInt();
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        boolean regexBased = isRegexBased();
        out.writeBoolean(regexBased);
        if (regexBased) {
            out.writeOptionalString(include);
            out.writeOptionalString(exclude);
        }
        boolean hasIncludes = includeValues != null;
        out.writeBoolean(hasIncludes);
        if (hasIncludes) {
            out.writeCollection(includeValues, StreamOutput::writeBytesRef);
        }
        boolean hasExcludes = excludeValues != null;
        out.writeBoolean(hasExcludes);
        if (hasExcludes) {
            out.writeCollection(excludeValues, StreamOutput::writeBytesRef);
        }
        out.writeVInt(incNumPartitions);
        out.writeVInt(incZeroBasedPartition);
    }

    /**
     * Terms adapter around doc values.
     */
    private static class DocValuesTerms extends Terms {

        private final SortedSetDocValues values;

        DocValuesTerms(SortedSetDocValues values) {
            this.values = values;
        }

        @Override
        public TermsEnum iterator() throws IOException {
            return values.termsEnum();
        }

        @Override
        public long size() throws IOException {
            return -1;
        }

        @Override
        public long getSumTotalTermFreq() throws IOException {
            return -1;
        }

        @Override
        public long getSumDocFreq() throws IOException {
            return -1;
        }

        @Override
        public int getDocCount() throws IOException {
            return -1;
        }

        @Override
        public boolean hasFreqs() {
            return false;
        }

        @Override
        public boolean hasOffsets() {
            return false;
        }

        @Override
        public boolean hasPositions() {
            return false;
        }

        @Override
        public boolean hasPayloads() {
            return false;
        }

    }

    private static Set<BytesRef> parseArrayToSet(XContentParser parser) throws IOException {
        final Set<BytesRef> set = new HashSet<>();
        if (parser.currentToken() != XContentParser.Token.START_ARRAY) {
            throw new ElasticsearchParseException("Missing start of array in include/exclude clause");
        }
        while (parser.nextToken() != XContentParser.Token.END_ARRAY) {
            if (parser.currentToken().isValue() == false) {
                throw new ElasticsearchParseException("Array elements in include/exclude clauses should be string values");
            }
            set.add(new BytesRef(parser.text()));
        }
        return set;
    }

    public boolean isRegexBased() {
        return include != null || exclude != null;
    }

    public boolean isPartitionBased() {
        return incNumPartitions > 0;
    }

    private static final int REGEX_FLAGS = RegExp.ALL | RegExp.DEPRECATED_COMPLEMENT;

    /**
     * Rejects a pattern the shard could never compile, before the aggregator is built. An unmapped field builds no
     * filter, so without this a malformed or over-long pattern on one would be accepted silently instead of failing as
     * it did when the request was parsed.
     */
    public void validateRegex(int maxRegexLength) {
        checkRegexLength(include, INCLUDE_FIELD, maxRegexLength);
        checkRegexLength(exclude, EXCLUDE_FIELD, maxRegexLength);
        parse(include, INCLUDE_FIELD);
        parse(exclude, EXCLUDE_FIELD);
    }

    /** As {@link #validateRegex(int)} with the index's limit; an aggregation without include or exclude passes null. */
    public static void validateRegex(@Nullable IncludeExclude includeExclude, AggregationContext context) {
        if (includeExclude != null) {
            includeExclude.validateRegex(context.getIndexSettings().getMaxRegexLength());
        }
    }

    private Automaton toAutomaton(int maxRegexLength, CircuitBreaker breaker) {
        if (include == null && exclude == null) {
            return null;
        }
        checkRegexLength(include, INCLUDE_FIELD, maxRegexLength);
        checkRegexLength(exclude, EXCLUDE_FIELD, maxRegexLength);
        // Each step's build is charged by the step; each result stays on the heap until the final DFA replaces it, so its
        // size is held here across the later steps.
        long held = 0;
        try {
            Automaton a = include != null ? compile(include, INCLUDE_FIELD, breaker) : Automata.makeAnyString();
            held += hold(a, breaker);
            if (exclude != null) {
                Automaton excludeNfa = compile(exclude, EXCLUDE_FIELD, breaker);
                held += hold(excludeNfa, breaker);
                Automaton excluded = determinize(excludeNfa, breaker);
                held += hold(excluded, breaker);
                a = CircuitBreakingOperations.minus(a, excluded, breaker, ChildMemoryCircuitBreaker.CATEGORY_REGEXP);
                held += hold(a, breaker);
            }
            return determinize(a, breaker);
        } catch (TooComplexToDeterminizeException e) {
            throw new IllegalArgumentException(
                "The regex used in the [include] or [exclude] of an aggregation is too complex to determinize",
                e
            );
        } finally {
            breaker.addWithoutBreaking(-held, ChildMemoryCircuitBreaker.CATEGORY_REGEXP);
        }
    }

    private static long hold(Automaton a, CircuitBreaker breaker) {
        long bytes = a.ramBytesUsed();
        breaker.addEstimateBytesAndMaybeBreak(bytes, ChildMemoryCircuitBreaker.CATEGORY_REGEXP);
        return bytes;
    }

    private static Automaton determinize(Automaton a, CircuitBreaker breaker) {
        return CircuitBreakingOperations.determinize(
            a,
            Operations.DEFAULT_DETERMINIZE_WORK_LIMIT,
            breaker,
            ChildMemoryCircuitBreaker.CATEGORY_REGEXP
        );
    }

    @Nullable
    @SuppressForbidden(reason = "TODO: replace with manual depth tracking before the overflow occurs")
    private static CircuitBreakingRegExp parse(@Nullable String regex, ParseField field) {
        if (regex == null) {
            return null;
        }
        try {
            return new CircuitBreakingRegExp(regex, REGEX_FLAGS, 0);
        } catch (StackOverflowError e) { // TODO: unsafe - replace with manual depth tracking
            throw tooDeeplyNested(field);
        }
    }

    /**
     * Builds the NFA with each step reserved on {@code breaker} while it runs, as the regexp query does: a short pattern of
     * nested bounded repeats expands to a size that no length limit catches.
     */
    private static Automaton compile(String regex, ParseField field, CircuitBreaker breaker) {
        try {
            return parse(regex, field).toAutomaton(breaker, ChildMemoryCircuitBreaker.CATEGORY_REGEXP);
        } catch (TooComplexToDeterminizeException e) {
            throw new IllegalArgumentException(
                "The regex used in the [" + field.getPreferredName() + "] of an aggregation is too complex to determinize",
                e
            );
        }
    }

    /** Lucene's parser recurses on nested groups; outside the aggregation-build guards this Error is fatal. */
    private static IllegalArgumentException tooDeeplyNested(ParseField field) {
        return new IllegalArgumentException(
            "The regex used in the [" + field.getPreferredName() + "] of an aggregation is too deeply nested"
        );
    }

    /**
     * Runs {@code build}, which compiles a DFA into its UTF-8 run form ({@code ByteRunAutomaton} or
     * {@code CompiledAutomaton}), with the peak heap the query path measured for that step reserved on {@code breaker}.
     */
    private static <T> T reserving(Automaton dfa, CircuitBreaker breaker, Supplier<T> build) {
        return reserving(new AutomatonQueryCostEstimator(dfa.ramBytesUsed()).estimate(), breaker, build);
    }

    /** Runs {@code build} with {@code reservation} bytes held on {@code breaker} for the duration, released whatever happens. */
    private static <T> T reserving(long reservation, CircuitBreaker breaker, Supplier<T> build) {
        breaker.addEstimateBytesAndMaybeBreak(reservation, ChildMemoryCircuitBreaker.CATEGORY_REGEXP);
        try {
            return build.get();
        } finally {
            breaker.addWithoutBreaking(-reservation, ChildMemoryCircuitBreaker.CATEGORY_REGEXP);
        }
    }

    private static void checkRegexLength(@Nullable String regex, ParseField field, int maxRegexLength) {
        if (regex != null && regex.length() > maxRegexLength) {
            throw new IllegalArgumentException(
                "The length of regex ["
                    + regex.length()
                    + "] used in the ["
                    + field.getPreferredName()
                    + "] of an aggregation has exceeded the allowed maximum of ["
                    + maxRegexLength
                    + "]. This maximum can be set by changing the ["
                    + IndexSettings.MAX_REGEX_LENGTH_SETTING.getKey()
                    + "] index level setting."
            );
        }
    }

    /**
     * @param maxRegexLength the index's {@link IndexSettings#MAX_REGEX_LENGTH_SETTING}; patterns longer than this are rejected
     *                       before compilation, the same bound the regexp query applies
     * @param breaker        charged with the automaton's estimated peak heap while it is built, the same accounting the
     *                       regexp query applies
     */
    public StringFilter convertToStringFilter(DocValueFormat format, int maxRegexLength, CircuitBreaker breaker) {
        if (isPartitionBased()) {
            return new PartitionedStringFilter();
        }
        return new SetAndRegexStringFilter(format, maxRegexLength, breaker);
    }

    /**
     * As {@link #convertToStringFilter(DocValueFormat, int, CircuitBreaker)} with the index's limit and the request breaker,
     * and charges the compiled pattern the filter keeps for the rest of the request; the context releases it with the search.
     */
    public StringFilter convertToStringFilter(DocValueFormat format, AggregationContext context) {
        StringFilter filter = convertToStringFilter(format, context.getIndexSettings().getMaxRegexLength(), context.breaker());
        context.addCircuitBreakerMemory(filter.ramBytesUsed(), ChildMemoryCircuitBreaker.CATEGORY_REGEXP);
        return filter;
    }

    private static SortedSet<BytesRef> parseForDocValues(SortedSet<BytesRef> endUserFormattedValues, DocValueFormat format) {
        SortedSet<BytesRef> result = endUserFormattedValues;
        if (endUserFormattedValues != null) {
            if (format != DocValueFormat.RAW) {
                result = new TreeSet<>();
                for (BytesRef formattedVal : endUserFormattedValues) {
                    result.add(format.parseBytesRef(formattedVal.utf8ToString()));
                }
            }
        }
        return result;
    }

    /**
     * As {@link #convertToOrdinalsFilter(DocValueFormat, int, CircuitBreaker, LongConsumer)}, with nothing charged for the accepted
     * ordinals that the caller keeps.
     */
    public OrdinalsFilter convertToOrdinalsFilter(DocValueFormat format, int maxRegexLength, CircuitBreaker breaker) {
        return convertToOrdinalsFilter(format, maxRegexLength, breaker, bytes -> {});
    }

    /**
     * @param maxRegexLength the index's {@link IndexSettings#MAX_REGEX_LENGTH_SETTING}; see {@link #convertToStringFilter}
     * @param breaker        see {@link #convertToStringFilter}; also holds, while the accepted ordinals are built, the second bit set
     *                       that a value list and a pattern need together
     * @param chargeRetained charged with the size of each accepted ordinals bit set before it is allocated, since the caller keeps it
     */
    public OrdinalsFilter convertToOrdinalsFilter(
        DocValueFormat format,
        int maxRegexLength,
        CircuitBreaker breaker,
        LongConsumer chargeRetained
    ) {
        if (isPartitionBased()) {
            return new PartitionedOrdinalsFilter(chargeRetained);
        }

        return new SetAndRegexOrdinalsFilter(format, maxRegexLength, breaker, chargeRetained);
    }

    /**
     * As {@link #convertToOrdinalsFilter(DocValueFormat, int, CircuitBreaker, LongConsumer)} with the index's limit and the request
     * breaker. The accepted ordinals are kept by the aggregator for the rest of the request, so they are charged under
     * {@link #ACCEPTED_ORDINALS_LABEL} and released with the search context. The compiled pattern is dropped once they are built.
     */
    public OrdinalsFilter convertToOrdinalsFilter(DocValueFormat format, AggregationContext context) {
        return convertToOrdinalsFilter(
            format,
            context.getIndexSettings().getMaxRegexLength(),
            context.breaker(),
            bytes -> context.addCircuitBreakerMemory(bytes, ACCEPTED_ORDINALS_LABEL)
        );
    }

    public LongFilter convertToLongFilter(DocValueFormat format) {

        if (isPartitionBased()) {
            return new PartitionedLongFilter();
        }

        int numValids = includeValues == null ? 0 : includeValues.size();
        int numInvalids = excludeValues == null ? 0 : excludeValues.size();
        SetBackedLongFilter result = new SetBackedLongFilter(numValids, numInvalids);
        if (includeValues != null) {
            for (BytesRef val : includeValues) {
                result.addAccept(format.parseLong(val.utf8ToString(), false, null));
            }
        }
        if (excludeValues != null) {
            for (BytesRef val : excludeValues) {
                result.addReject(format.parseLong(val.utf8ToString(), false, null));
            }
        }
        return result;
    }

    public LongFilter convertToDoubleFilter() {
        if (isPartitionBased()) {
            return new PartitionedLongFilter();
        }

        int numValids = includeValues == null ? 0 : includeValues.size();
        int numInvalids = excludeValues == null ? 0 : excludeValues.size();
        SetBackedLongFilter result = new SetBackedLongFilter(numValids, numInvalids);
        if (includeValues != null) {
            for (BytesRef val : includeValues) {
                double dval = Double.parseDouble(val.utf8ToString());
                result.addAccept(NumericUtils.doubleToSortableLong(dval));
            }
        }
        if (excludeValues != null) {
            for (BytesRef val : excludeValues) {
                double dval = Double.parseDouble(val.utf8ToString());
                result.addReject(NumericUtils.doubleToSortableLong(dval));
            }
        }
        return result;
    }

    @Override
    public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
        if (include != null) {
            builder.field(INCLUDE_FIELD.getPreferredName(), include);
        } else if (includeValues != null) {
            builder.startArray(INCLUDE_FIELD.getPreferredName());
            for (BytesRef value : includeValues) {
                builder.value(value.utf8ToString());
            }
            builder.endArray();
        } else if (isPartitionBased()) {
            builder.startObject(INCLUDE_FIELD.getPreferredName());
            builder.field(PARTITION_FIELD.getPreferredName(), incZeroBasedPartition);
            builder.field(NUM_PARTITIONS_FIELD.getPreferredName(), incNumPartitions);
            builder.endObject();
        }
        if (exclude != null) {
            builder.field(EXCLUDE_FIELD.getPreferredName(), exclude);
        } else if (excludeValues != null) {
            builder.startArray(EXCLUDE_FIELD.getPreferredName());
            for (BytesRef value : excludeValues) {
                builder.value(value.utf8ToString());
            }
            builder.endArray();
        }
        return builder;
    }

    @Override
    public int hashCode() {
        return Objects.hash(include, exclude, includeValues, excludeValues, incZeroBasedPartition, incNumPartitions);
    }

    @Override
    public boolean equals(Object obj) {
        if (obj == null) {
            return false;
        }
        if (getClass() != obj.getClass()) {
            return false;
        }
        IncludeExclude other = (IncludeExclude) obj;
        return Objects.equals(include, other.include)
            && Objects.equals(exclude, other.exclude)
            && Objects.equals(includeValues, other.includeValues)
            && Objects.equals(excludeValues, other.excludeValues)
            && Objects.equals(incZeroBasedPartition, other.incZeroBasedPartition)
            && Objects.equals(incNumPartitions, other.incNumPartitions);
    }

}
