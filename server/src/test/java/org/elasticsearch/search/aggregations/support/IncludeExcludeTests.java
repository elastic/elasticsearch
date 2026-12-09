/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.search.aggregations.support;

import org.apache.lucene.index.DocValues;
import org.apache.lucene.index.SortedSetDocValues;
import org.apache.lucene.tests.util.automaton.AutomatonTestUtil;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.LongBitSet;
import org.apache.lucene.util.automaton.Automaton;
import org.apache.lucene.util.automaton.RegExp;
import org.apache.lucene.util.automaton.TooComplexToDeterminizeException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.fielddata.AbstractSortedSetDocValues;
import org.elasticsearch.lucene.search.cost.LongBitSetCost;
import org.elasticsearch.lucene.util.automaton.CircuitBreakingRegExp;
import org.elasticsearch.search.DocValueFormat;
import org.elasticsearch.search.aggregations.bucket.terms.IncludeExclude;
import org.elasticsearch.search.aggregations.bucket.terms.IncludeExclude.OrdinalsFilter;
import org.elasticsearch.search.aggregations.bucket.terms.IncludeExclude.StringFilter;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.IndexSettingsModule;
import org.elasticsearch.xcontent.ParseField;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongConsumer;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class IncludeExcludeTests extends ESTestCase {

    private static final int DEFAULT_MAX_REGEX_LENGTH = IndexSettings.MAX_REGEX_LENGTH_SETTING.getDefault(Settings.EMPTY);
    private static final CircuitBreaker BREAKER = new NoopCircuitBreaker("test");
    private static final LongConsumer DO_NOTHING = bytes -> {};

    public static IncludeExclude randomIncludeExclude() {
        switch (randomInt(7)) {
            case 0:
                return new IncludeExclude("incl*de", null, null, null);
            case 1:
                return new IncludeExclude("incl*de", "excl*de", null, null);
            case 2:
                return new IncludeExclude("incl*de", null, null, new TreeSet<>(Set.of(newBytesRef("exclude"))));
            case 3:
                return new IncludeExclude(null, "excl*de", null, null);
            case 4:
                return new IncludeExclude(null, "excl*de", new TreeSet<>(Set.of(newBytesRef("include"))), null);
            case 5:
                return new IncludeExclude(null, null, new TreeSet<>(Set.of(newBytesRef("include"))), null);
            case 6:
                return new IncludeExclude(
                    null,
                    null,
                    new TreeSet<>(Set.of(newBytesRef("include"))),
                    new TreeSet<>(Set.of(newBytesRef("exclude")))
                );
            case 7:
                return new IncludeExclude(null, null, null, new TreeSet<>(Set.of(newBytesRef("exclude"))));
            default:
                throw new IllegalArgumentException("got unexpected parameter, expected 0 <= x <= 7");
        }
    }

    public void testEmptyTermsWithOrds() throws IOException {
        IncludeExclude inexcl = new IncludeExclude(null, null, new TreeSet<>(Set.of(new BytesRef("foo"))), null);
        OrdinalsFilter filter = inexcl.convertToOrdinalsFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, BREAKER, DO_NOTHING);
        LongBitSet acceptedOrds = filter.acceptedGlobalOrdinals(DocValues.emptySortedSet());
        assertEquals(0, acceptedOrds.length());

        inexcl = new IncludeExclude(null, null, null, new TreeSet<>(Set.of(new BytesRef("foo"))));
        filter = inexcl.convertToOrdinalsFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, BREAKER, DO_NOTHING);
        acceptedOrds = filter.acceptedGlobalOrdinals(DocValues.emptySortedSet());
        assertEquals(0, acceptedOrds.length());
    }

    private void testCaseTermAccept(IncludeExclude inexcl, boolean accept) throws IOException {
        BytesRef value = new BytesRef("foo");

        SortedSetDocValues ords = new AbstractSortedSetDocValues() {

            boolean consumed = true;

            @Override
            public boolean advanceExact(int docID) {
                consumed = false;
                return true;
            }

            @Override
            public long nextOrd() {
                assert consumed == false;
                consumed = true;
                return 0;
            }

            @Override
            public int docValueCount() {
                return 1;
            }

            @Override
            public BytesRef lookupOrd(long ord) {
                assertEquals(0, ord);
                return value;
            }

            @Override
            public long getValueCount() {
                return 1;
            }

        };
        OrdinalsFilter ordFilter = inexcl.convertToOrdinalsFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, BREAKER, DO_NOTHING);
        LongBitSet acceptedOrds = ordFilter.acceptedGlobalOrdinals(ords);
        assertEquals(1, acceptedOrds.length());
        assertEquals(acceptedOrds.get(0), accept);

        StringFilter strFilter = inexcl.convertToStringFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, BREAKER);
        assertEquals(strFilter.accept(value), accept);
    }

    public void testTermAccept() throws IOException {
        SortedSet<BytesRef> fooSet = new TreeSet<>(Set.of(new BytesRef("foo")));
        SortedSet<BytesRef> barSet = new TreeSet<>(Set.of(new BytesRef("bar")));
        String fooRgx = "f.*";
        String barRgx = "b.*";

        // exclude foo: "foo" is not accepted
        testCaseTermAccept(new IncludeExclude(null, null, null, fooSet), false);
        testCaseTermAccept(new IncludeExclude(null, fooRgx, null, null), false);

        // exclude bar: "foo" is accepted
        testCaseTermAccept(new IncludeExclude(null, null, null, barSet), true);
        testCaseTermAccept(new IncludeExclude(null, barRgx, null, null), true);

        // include foo: "foo" is accepted
        testCaseTermAccept(new IncludeExclude(null, null, fooSet, null), true);
        testCaseTermAccept(new IncludeExclude(fooRgx, null, null, null), true);

        // include bar: "foo" is not accepted
        testCaseTermAccept(new IncludeExclude(null, null, barSet, null), false);
        testCaseTermAccept(new IncludeExclude(barRgx, null, null, null), false);

        // include foo, exclude foo: "foo" is not accepted
        testCaseTermAccept(new IncludeExclude(null, null, fooSet, fooSet), false);
        testCaseTermAccept(new IncludeExclude(null, fooRgx, fooSet, null), false);
        testCaseTermAccept(new IncludeExclude(fooRgx, null, null, fooSet), false);
        testCaseTermAccept(new IncludeExclude(fooRgx, fooRgx, null, null), false);

        // include foo, exclude bar: "foo" is accepted
        testCaseTermAccept(new IncludeExclude(null, null, fooSet, barSet), true);
        testCaseTermAccept(new IncludeExclude(null, barRgx, fooSet, null), true);
        testCaseTermAccept(new IncludeExclude(fooRgx, null, null, barSet), true);
        testCaseTermAccept(new IncludeExclude(fooRgx, barRgx, null, null), true);

        // include bar, exclude foo: "foo" is not accepted
        testCaseTermAccept(new IncludeExclude(null, null, barSet, fooSet), false);
        testCaseTermAccept(new IncludeExclude(null, fooRgx, barSet, null), false);
        testCaseTermAccept(new IncludeExclude(barRgx, null, null, fooSet), false);
        testCaseTermAccept(new IncludeExclude(barRgx, fooRgx, null, null), false);

        // include bar, exclude bar: "foo" is not accepted
        testCaseTermAccept(new IncludeExclude(null, null, barSet, barSet), false);
        testCaseTermAccept(new IncludeExclude(null, barRgx, barSet, null), false);
        testCaseTermAccept(new IncludeExclude(barRgx, null, null, barSet), false);
        testCaseTermAccept(new IncludeExclude(barRgx, barRgx, null, null), false);
    }

    /**
     * Every shape keeps one bit set of one bit per value of the field, so each is charged exactly that, once. The second set that a
     * value list and a pattern need together is held on the breaker only while they are built.
     */
    public void testAcceptedOrdinalsChargeTheBitSetTheyKeep() throws IOException {
        int valueCount = between(2, 100_000);
        SortedSetDocValues ords = termDictionary(valueCount);
        long bitSetBytes = LongBitSetCost.bytes(valueCount);
        // The first and last values of the field, and one past it.
        SortedSet<BytesRef> values = new TreeSet<>(Set.of(term(0), term(valueCount - 1), term(valueCount)));
        for (IncludeExclude inexcl : List.of(
            new IncludeExclude(null, null, values, null),
            new IncludeExclude(null, null, null, values),
            new IncludeExclude(null, null, values, values),
            new IncludeExclude("t-00000.*", null, null, null),
            new IncludeExclude(null, "t-00000.*", null, null),
            new IncludeExclude("t-00000.*", null, null, values),
            new IncludeExclude(null, "t-00000.*", values, null),
            new IncludeExclude(0, between(1, 10))
        )) {
            CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(100));
            AtomicLong charged = new AtomicLong();
            LongBitSet accepted = inexcl.convertToOrdinalsFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, breaker, charged::addAndGet)
                .acceptedGlobalOrdinals(ords);
            assertEquals(Strings.toString(inexcl, false, false), bitSetBytes, charged.get());
            assertEquals(accepted.ramBytesUsed(), charged.get());
            assertEquals("nothing is left on the breaker after the build", 0L, breaker.getUsed());
        }
    }

    /** The charge is made before the bit set is allocated, so a full breaker refuses it. */
    public void testAcceptedOrdinalsChargeTripsTheBreaker() {
        int valueCount = 1_000_000;
        SortedSetDocValues ords = termDictionary(valueCount);
        IncludeExclude inexcl = randomFrom(
            new IncludeExclude(null, null, new TreeSet<>(Set.of(term(1))), null),
            new IncludeExclude("t-0000001", null, null, null),
            new IncludeExclude(0, 2)
        );
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofKb(64));
        expectThrows(
            CircuitBreakingException.class,
            () -> inexcl.convertToOrdinalsFilter(
                DocValueFormat.RAW,
                DEFAULT_MAX_REGEX_LENGTH,
                BREAKER,
                bytes -> breaker.addEstimateBytesAndMaybeBreak(bytes, IncludeExclude.ACCEPTED_ORDINALS_LABEL)
            ).acceptedGlobalOrdinals(ords)
        );
        assertEquals(0L, breaker.getUsed());
    }

    /**
     * The {@link AggregationContext} variant charges the kept set to the context under {@link IncludeExclude#ACCEPTED_ORDINALS_LABEL},
     * for the search context to release when it closes, before the set is allocated, so a breaker that refuses that label fails the
     * build. The context is a mock: the real one charges
     * through its {@code SearchExecutionContext}, which needs a whole search context with a request breaker to build, and
     * {@code AggregatorTestCase} builds one without a breaker. The size of the charge is covered by the tests above.
     */
    public void testContextChargesAcceptedOrdinalsUnderTheLabel() throws IOException {
        int valueCount = 1_000_000;
        SortedSetDocValues ords = termDictionary(valueCount);
        IncludeExclude inexcl = new IncludeExclude(null, null, new TreeSet<>(Set.of(term(1))), null);

        AggregationContext context = mockContext();
        LongBitSet accepted = inexcl.convertToOrdinalsFilter(DocValueFormat.RAW, context).acceptedGlobalOrdinals(ords);
        assertTrue(accepted.get(1));
        verify(context).addCircuitBreakerMemory(anyLong(), anyString());
        verify(context).addCircuitBreakerMemory(LongBitSetCost.bytes(valueCount), IncludeExclude.ACCEPTED_ORDINALS_LABEL);

        AcceptedOrdinalsBreaker refusing = new AcceptedOrdinalsBreaker(true);
        AggregationContext full = mockContext();
        doAnswer(invocation -> {
            refusing.addEstimateBytesAndMaybeBreak(invocation.getArgument(0), invocation.getArgument(1));
            return null;
        }).when(full).addCircuitBreakerMemory(anyLong(), anyString());
        CircuitBreakingException e = expectThrows(
            CircuitBreakingException.class,
            () -> inexcl.convertToOrdinalsFilter(DocValueFormat.RAW, full).acceptedGlobalOrdinals(ords)
        );
        assertThat(e.getMessage(), containsString("[" + IncludeExclude.ACCEPTED_ORDINALS_LABEL + "]"));
        assertEquals("the refused charge is the kept set", LongBitSetCost.bytes(valueCount), refusing.reserved);
        assertEquals("nothing is held after the refusal", 0L, refusing.held);
    }

    private static AggregationContext mockContext() {
        AggregationContext context = mock(AggregationContext.class);
        when(context.getIndexSettings()).thenReturn(IndexSettingsModule.newIndexSettings("test", Settings.EMPTY));
        when(context.breaker()).thenReturn(BREAKER);
        return context;
    }

    /**
     * A value list and an exclude pattern build a second set to AND with the first. It is reserved on the breaker while it is live, so
     * a breaker that refuses it fails the build, and the reservation is released either way. The breaker refuses only this label:
     * compiling the pattern reserves at least {@code AutomatonQueryCostEstimator}'s floor of 128 KiB on the same breaker, more than the
     * set, so no byte limit could let the pattern compile and still stop the set.
     */
    public void testSecondBitSetOfValueListAndPatternIsReserved() throws IOException {
        int valueCount = 1_000_000;
        SortedSetDocValues ords = termDictionary(valueCount);
        long bitSetBytes = LongBitSetCost.bytes(valueCount);
        IncludeExclude inexcl = new IncludeExclude(null, "t-0000002", new TreeSet<>(Set.of(term(1), term(2))), null);

        AcceptedOrdinalsBreaker refusing = new AcceptedOrdinalsBreaker(true);
        OrdinalsFilter refused = inexcl.convertToOrdinalsFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, refusing, DO_NOTHING);
        expectThrows(CircuitBreakingException.class, () -> refused.acceptedGlobalOrdinals(ords));
        assertEquals("the second set is checked against the breaker", bitSetBytes, refusing.reserved);
        assertEquals("nothing is held after the refusal", 0L, refusing.held);

        AcceptedOrdinalsBreaker recording = new AcceptedOrdinalsBreaker(false);
        LongBitSet accepted = inexcl.convertToOrdinalsFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, recording, DO_NOTHING)
            .acceptedGlobalOrdinals(ords);
        assertTrue(accepted.get(1));
        assertFalse(accepted.get(2));
        assertEquals("the second set is reserved under the label", bitSetBytes, recording.reserved);
        assertEquals("and released after the build", 0L, recording.held);
    }

    /** Records reservations under {@link IncludeExclude#ACCEPTED_ORDINALS_LABEL}, and optionally refuses them; other labels pass. */
    private static final class AcceptedOrdinalsBreaker extends NoopCircuitBreaker {
        private final boolean refuse;
        private long reserved;
        private long held;

        AcceptedOrdinalsBreaker(boolean refuse) {
            super("test");
            this.refuse = refuse;
        }

        @Override
        public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
            if (label.equals(IncludeExclude.ACCEPTED_ORDINALS_LABEL)) {
                reserved += bytes;
                if (refuse) {
                    throw new CircuitBreakingException("refused [" + bytes + "] for [" + label + "]", bytes, 0, Durability.TRANSIENT);
                }
                held += bytes;
            }
        }

        @Override
        public void addWithoutBreaking(long bytes, String label) {
            if (label.equals(IncludeExclude.ACCEPTED_ORDINALS_LABEL)) {
                held += bytes;
            }
        }
    }

    private static BytesRef term(int ord) {
        return new BytesRef(String.format(Locale.ROOT, "t-%07d", ord));
    }

    /** The term dictionary of a field whose ordinal {@code i} is {@link #term(int) term(i)}, without any documents. */
    private static SortedSetDocValues termDictionary(int valueCount) {
        return new AbstractSortedSetDocValues() {
            @Override
            public boolean advanceExact(int target) {
                throw new UnsupportedOperationException();
            }

            @Override
            public long nextOrd() {
                throw new UnsupportedOperationException();
            }

            @Override
            public int docValueCount() {
                throw new UnsupportedOperationException();
            }

            @Override
            public BytesRef lookupOrd(long ord) {
                return term(Math.toIntExact(ord));
            }

            @Override
            public long getValueCount() {
                return valueCount;
            }
        };
    }

    public void testPartitionedEquals() throws IOException {
        IncludeExclude serialized = serialize(new IncludeExclude(3, 20), IncludeExclude.INCLUDE_FIELD);
        assertFalse(serialized.isRegexBased());
        assertTrue(serialized.isPartitionBased());

        IncludeExclude same = new IncludeExclude(3, 20);
        assertEquals(serialized, same);
        assertEquals(serialized.hashCode(), same.hashCode());

        IncludeExclude differentParam1 = new IncludeExclude(4, 20);
        assertFalse(serialized.equals(differentParam1));
        assertTrue(serialized.hashCode() != differentParam1.hashCode());

        IncludeExclude differentParam2 = new IncludeExclude(3, 21);
        assertFalse(serialized.equals(differentParam2));
        assertTrue(serialized.hashCode() != differentParam2.hashCode());
    }

    public void testExactIncludeValuesEquals() throws IOException {
        SortedSet<BytesRef> incValues = new TreeSet<>(Set.of(new BytesRef("a"), new BytesRef("b")));
        SortedSet<BytesRef> differentIncValues = new TreeSet<>(Set.of(new BytesRef("a"), new BytesRef("c")));
        IncludeExclude serialized = serialize(new IncludeExclude(null, null, incValues, null), IncludeExclude.INCLUDE_FIELD);
        assertFalse(serialized.isPartitionBased());
        assertFalse(serialized.isRegexBased());

        IncludeExclude same = new IncludeExclude(null, null, incValues, null);
        assertEquals(serialized, same);
        assertEquals(serialized.hashCode(), same.hashCode());

        IncludeExclude different = new IncludeExclude(null, null, differentIncValues, null);
        assertFalse(serialized.equals(different));
        assertTrue(serialized.hashCode() != different.hashCode());
    }

    public void testExactExcludeValuesEquals() throws IOException {
        SortedSet<BytesRef> excValues = new TreeSet<>(Set.of(new BytesRef("a"), new BytesRef("b")));
        SortedSet<BytesRef> differentExcValues = new TreeSet<>(Set.of(new BytesRef("a"), new BytesRef("c")));
        IncludeExclude serialized = serialize(new IncludeExclude(null, null, null, excValues), IncludeExclude.EXCLUDE_FIELD);
        assertFalse(serialized.isPartitionBased());
        assertFalse(serialized.isRegexBased());

        IncludeExclude same = new IncludeExclude(null, null, null, excValues);
        assertEquals(serialized, same);
        assertEquals(serialized.hashCode(), same.hashCode());

        IncludeExclude different = new IncludeExclude(null, null, null, differentExcValues);
        assertFalse(serialized.equals(different));
        assertTrue(serialized.hashCode() != different.hashCode());
    }

    public void testRegexInclude() throws IOException {
        String incRegex = "foo.*";
        String differentRegex = "bar.*";
        IncludeExclude serialized = serialize(new IncludeExclude(incRegex, null, null, null), IncludeExclude.INCLUDE_FIELD);
        assertFalse(serialized.isPartitionBased());
        assertTrue(serialized.isRegexBased());

        IncludeExclude same = new IncludeExclude(incRegex, null, null, null);
        assertEquals(serialized, same);
        assertEquals(serialized.hashCode(), same.hashCode());

        IncludeExclude different = new IncludeExclude(differentRegex, null, null, null);
        assertFalse(serialized.equals(different));
        assertTrue(serialized.hashCode() != different.hashCode());
    }

    public void testRegexExclude() throws IOException {
        String excRegex = "foo.*";
        String differentRegex = "bar.*";
        IncludeExclude serialized = serialize(new IncludeExclude(null, excRegex, null, null), IncludeExclude.EXCLUDE_FIELD);
        assertFalse(serialized.isPartitionBased());
        assertTrue(serialized.isRegexBased());

        IncludeExclude same = new IncludeExclude(null, excRegex, null, null);
        assertEquals(serialized, same);
        assertEquals(serialized.hashCode(), same.hashCode());

        IncludeExclude different = new IncludeExclude(null, differentRegex, null, null);
        assertFalse(serialized.equals(different));
        assertTrue(serialized.hashCode() != different.hashCode());
    }

    // Serializes/deserializes an IncludeExclude statement with a single clause
    private IncludeExclude serialize(IncludeExclude incExc, ParseField field) throws IOException {
        XContentBuilder builder = XContentFactory.contentBuilder(randomFrom(XContentType.values()));
        if (randomBoolean()) {
            builder.prettyPrint();
        }
        builder.startObject();
        incExc.toXContent(builder, ToXContent.EMPTY_PARAMS);
        builder.endObject();

        try (XContentParser parser = createParser(builder)) {
            XContentParser.Token token = parser.nextToken();
            assertEquals(token, XContentParser.Token.START_OBJECT);
            token = parser.nextToken();
            assertEquals(token, XContentParser.Token.FIELD_NAME);
            assertEquals(field.getPreferredName(), parser.currentName());
            token = parser.nextToken();

            if (field.getPreferredName().equalsIgnoreCase("include")) {
                return IncludeExclude.parseInclude(parser);
            } else if (field.getPreferredName().equalsIgnoreCase("exclude")) {
                return IncludeExclude.parseExclude(parser);
            } else {
                throw new IllegalArgumentException("Unexpected field name serialized in test: " + field.getPreferredName());
            }
        }
    }

    /**
     * {@code equals} compares the pattern text, so only the filters show whether a deserialized pattern compiles with the
     * same flags as the parsed one, that is whether {@code ~} is the complement operator on both sides of the wire.
     */
    public void testComplementOperatorSurvivesSerialization() throws IOException {
        IncludeExclude original = new IncludeExclude("a.*&~(.*e)", null, null, null);
        IncludeExclude copy = copyWriteable(original, writableRegistry(), IncludeExclude::new);
        for (IncludeExclude inexcl : List.of(original, copy)) {
            StringFilter filter = inexcl.convertToStringFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, BREAKER);
            assertTrue(filter.accept(new BytesRef("application")));
            assertFalse(filter.accept(new BytesRef("apple")));
        }
    }

    /**
     * The same check over random patterns. {@code randomRegexp} rarely writes a {@code ~} of its own, so two of the three
     * shapes add one. A pattern the parsed side refuses must be refused after the round trip too.
     */
    public void testRandomRegexpsFilterAlikeAfterSerialization() throws IOException {
        int checked = 0;
        for (int i = 0; i < 300; i++) {
            String operand = "(" + AutomatonTestUtil.randomRegexp(random()) + ")";
            String pattern = switch (between(0, 2)) {
                case 0 -> operand;
                case 1 -> "~" + operand;
                case 2 -> operand + "&~(" + AutomatonTestUtil.randomRegexp(random()) + ")";
                default -> throw new AssertionError();
            };
            IncludeExclude original = new IncludeExclude(pattern, null, null, null);
            IncludeExclude copy = copyWriteable(original, writableRegistry(), IncludeExclude::new);
            StringFilter expected;
            try {
                expected = original.convertToStringFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, BREAKER);
            } catch (IllegalArgumentException e) {
                expectThrows(
                    IllegalArgumentException.class,
                    () -> copy.convertToStringFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, BREAKER)
                );
                continue;
            }
            StringFilter actual = copy.convertToStringFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, BREAKER);
            for (int j = 0; j < 20; j++) {
                // half the terms reuse the pattern's own characters, so its literals have a chance to match
                BytesRef term = new BytesRef(randomBoolean() ? randomAlphaOfLengthBetween(0, 8) : randomSubsequence(pattern));
                assertEquals("[" + pattern + "] on [" + term.utf8ToString() + "]", expected.accept(term), actual.accept(term));
            }
            checked++;
        }
        assertThat(checked, greaterThanOrEqualTo(100));
    }

    private static String randomSubsequence(String text) {
        StringBuilder term = new StringBuilder();
        text.codePoints().filter(c -> randomBoolean()).forEach(term::appendCodePoint);
        return term.toString();
    }

    public void testRegexIncludeAndExclude() throws IOException {
        String incRegex = "foo.*";
        String excRegex = "football";
        String differentExcRegex = "foosball";
        IncludeExclude serialized = serializeMixedRegex(new IncludeExclude(incRegex, excRegex, null, null));
        assertFalse(serialized.isPartitionBased());
        assertTrue(serialized.isRegexBased());

        IncludeExclude same = new IncludeExclude(incRegex, excRegex, null, null);
        assertEquals(serialized, same);
        assertEquals(serialized.hashCode(), same.hashCode());

        IncludeExclude different = new IncludeExclude(incRegex, differentExcRegex, null, null);
        assertFalse(serialized.equals(different));
        assertTrue(serialized.hashCode() != different.hashCode());
    }

    public void testRegexIncludeAndSetExclude() throws IOException {
        String incRegex = "foo.*";
        SortedSet<BytesRef> excValues = new TreeSet<>(Set.of(new BytesRef("a"), new BytesRef("b")));
        String differentIncRegex = "foosball";
        SortedSet<BytesRef> differentExcValues = new TreeSet<>(Set.of(new BytesRef("a"), new BytesRef("c")));

        IncludeExclude serialized = serializeMixedRegex(new IncludeExclude(incRegex, null, null, excValues));
        assertFalse(serialized.isPartitionBased());
        assertTrue(serialized.isRegexBased());

        IncludeExclude same = new IncludeExclude(incRegex, null, null, excValues);
        assertEquals(serialized, same);
        assertEquals(serialized.hashCode(), same.hashCode());

        IncludeExclude differentInc = new IncludeExclude(differentIncRegex, null, null, excValues);
        assertFalse(serialized.equals(differentInc));
        assertTrue(serialized.hashCode() != differentInc.hashCode());

        IncludeExclude differentExc = new IncludeExclude(incRegex, null, null, differentExcValues);
        assertFalse(serialized.equals(differentExc));
        assertTrue(serialized.hashCode() != differentExc.hashCode());
    }

    public void testSetIncludeAndRegexExclude() throws IOException {
        SortedSet<BytesRef> incValues = new TreeSet<>(Set.of(new BytesRef("a"), new BytesRef("b")));
        String excRegex = "foo.*";
        SortedSet<BytesRef> differentIncValues = new TreeSet<>(Set.of(new BytesRef("a"), new BytesRef("c")));
        String differentExcRegex = "foosball";

        IncludeExclude serialized = serializeMixedRegex(new IncludeExclude(null, excRegex, incValues, null));
        assertFalse(serialized.isPartitionBased());
        assertTrue(serialized.isRegexBased());

        IncludeExclude same = new IncludeExclude(null, excRegex, incValues, null);
        assertEquals(serialized, same);
        assertEquals(serialized.hashCode(), same.hashCode());

        IncludeExclude differentInc = new IncludeExclude(null, excRegex, differentIncValues, null);
        assertFalse(serialized.equals(differentInc));
        assertTrue(serialized.hashCode() != differentInc.hashCode());

        IncludeExclude differentExc = new IncludeExclude(null, differentExcRegex, incValues, null);
        assertFalse(serialized.equals(differentExc));
        assertTrue(serialized.hashCode() != differentExc.hashCode());
    }

    // Serializes/deserializes the IncludeExclude statement with include AND
    // exclude clauses
    private IncludeExclude serializeMixedRegex(IncludeExclude incExc) throws IOException {
        XContentBuilder builder = XContentFactory.contentBuilder(randomFrom(XContentType.values()));
        if (randomBoolean()) {
            builder.prettyPrint();
        }
        builder.startObject();
        incExc.toXContent(builder, ToXContent.EMPTY_PARAMS);
        builder.endObject();

        try (XContentParser parser = createParser(builder)) {
            XContentParser.Token token = parser.nextToken();
            assertEquals(token, XContentParser.Token.START_OBJECT);

            IncludeExclude inc = null;
            IncludeExclude exc = null;
            while ((token = parser.nextToken()) != XContentParser.Token.END_OBJECT) {
                assertEquals(XContentParser.Token.FIELD_NAME, token);
                if (IncludeExclude.INCLUDE_FIELD.match(parser.currentName(), parser.getDeprecationHandler())) {
                    token = parser.nextToken();
                    inc = IncludeExclude.parseInclude(parser);
                } else if (IncludeExclude.EXCLUDE_FIELD.match(parser.currentName(), parser.getDeprecationHandler())) {
                    token = parser.nextToken();
                    exc = IncludeExclude.parseExclude(parser);
                } else {
                    throw new IllegalArgumentException("Unexpected field name serialized in test: " + parser.currentName());
                }
            }
            assertNotNull(inc);
            assertNotNull(exc);
            // Include and Exclude clauses are parsed independently and then merged
            return IncludeExclude.merge(inc, exc);
        }
    }

    public void testInvalidIncludeExcludeCombination() {
        SortedSet<BytesRef> values = new TreeSet<>(Set.of(new BytesRef("foo")));
        String regex = "foo";

        expectThrows(IllegalArgumentException.class, () -> new IncludeExclude((String) null, null, null, null));
        expectThrows(IllegalArgumentException.class, () -> new IncludeExclude(regex, null, values, null));
        expectThrows(IllegalArgumentException.class, () -> new IncludeExclude(null, regex, null, values));
    }

    public void testRegexLongerThanLimitIsRejectedBeforeCompilation() {
        String regex = "a".repeat(DEFAULT_MAX_REGEX_LENGTH + 1);
        for (IncludeExclude inexcl : List.of(
            new IncludeExclude(regex, null, null, null),
            new IncludeExclude(null, regex, null, null),
            new IncludeExclude("a", regex, null, null)
        )) {
            IllegalArgumentException e = expectThrows(
                IllegalArgumentException.class,
                () -> inexcl.convertToStringFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, BREAKER)
            );
            assertThat(e.getMessage(), containsString("The length of regex [" + regex.length() + "]"));
            assertThat(e.getMessage(), containsString("allowed maximum of [" + DEFAULT_MAX_REGEX_LENGTH + "]"));
            assertThat(e.getMessage(), containsString(IndexSettings.MAX_REGEX_LENGTH_SETTING.getKey()));
            e = expectThrows(
                IllegalArgumentException.class,
                () -> inexcl.convertToOrdinalsFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, BREAKER, DO_NOTHING)
            );
            assertThat(e.getMessage(), containsString(IndexSettings.MAX_REGEX_LENGTH_SETTING.getKey()));
        }
    }

    public void testRegexAtLimitCompiles() {
        String regex = "a".repeat(DEFAULT_MAX_REGEX_LENGTH);
        StringFilter filter = new IncludeExclude(regex, null, null, null).convertToStringFilter(
            DocValueFormat.RAW,
            DEFAULT_MAX_REGEX_LENGTH,
            BREAKER
        );
        assertTrue(filter.accept(new BytesRef(regex)));
        assertFalse(filter.accept(new BytesRef("b")));
    }

    /**
     * A short pattern of nested bounded repeats expands to a state count no length limit catches; building it must trip the
     * breaker rather than exhaust the heap. The 1 MB limit is far below what this pattern's NFA would need.
     */
    public void testHugeRegexTripsTheBreaker() {
        IncludeExclude inexcl = new IncludeExclude("[ab]{1000}{300}{20}", null, null, null);
        CircuitBreaker limited = newLimitedBreaker(ByteSizeValue.ofMb(1));
        expectThrows(
            CircuitBreakingException.class,
            () -> inexcl.convertToStringFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, limited)
        );
        assertEquals("the reservation is released on failure", 0L, limited.getUsed());
    }

    /**
     * The ordinals filter compiles its pattern into a {@code CompiledAutomaton}, whose peak is reserved on the breaker while it is
     * built, as the string filter's run automaton is. That reservation is at least {@code AutomatonQueryCostEstimator}'s floor of
     * 128 KiB, while this short pattern's parse and determinize steps take a few KiB, so a 64 KiB limit trips on that reservation
     * alone. Nothing is held after the build, whether it fails or succeeds.
     */
    public void testOrdinalsFilterCompileTripsTheBreaker() {
        IncludeExclude inexcl = new IncludeExclude("t-00000.*", null, null, null);
        CircuitBreaker small = newLimitedBreaker(ByteSizeValue.ofKb(64));
        expectThrows(
            CircuitBreakingException.class,
            () -> inexcl.convertToOrdinalsFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, small, DO_NOTHING)
        );
        assertEquals("the reservation is released on failure", 0L, small.getUsed());

        CircuitBreaker roomy = newLimitedBreaker(ByteSizeValue.ofMb(1));
        inexcl.convertToOrdinalsFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, roomy, DO_NOTHING);
        assertEquals("the reservation is released after the build", 0L, roomy.getUsed());
    }

    /**
     * Validation runs before the aggregator is built, so an unmapped field, which builds no filter, still rejects a pattern
     * that could never compile; and a pattern that passes validation must not be compiled by it.
     */
    public void testValidateRegexRejectsMalformedAndOverLongPatterns() {
        expectThrows(
            IllegalArgumentException.class,
            () -> new IncludeExclude("[", null, null, null).validateRegex(DEFAULT_MAX_REGEX_LENGTH)
        );
        expectThrows(
            IllegalArgumentException.class,
            () -> new IncludeExclude("a", "(", null, null).validateRegex(DEFAULT_MAX_REGEX_LENGTH)
        );
        String tooLong = "a".repeat(DEFAULT_MAX_REGEX_LENGTH + 1);
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> new IncludeExclude(null, tooLong, null, null).validateRegex(DEFAULT_MAX_REGEX_LENGTH)
        );
        assertThat(e.getMessage(), containsString("The length of regex [" + tooLong.length() + "] used in the [exclude]"));
        // Would OOM if validation compiled the automaton rather than only parsing the pattern.
        new IncludeExclude("[ab]{1000}{1000}{1000}", null, null, null).validateRegex(DEFAULT_MAX_REGEX_LENGTH);
    }

    /**
     * Two patterns that each compile cheaply but whose {@code minus} is a product of the two, dense because the exclude is a
     * class of many separate ranges: every product state carries one transition per range. The build is charged as it
     * grows, so it trips a small limit and succeeds, with everything released, on a large one.
     */
    public void testExcludeProductIsChargedToTheBreaker() {
        StringBuilder ranges = new StringBuilder("[");
        for (int i = 0; i < 100; i++) {
            ranges.append((char) (0x100 + 2 * i));
        }
        ranges.append(']');
        IncludeExclude inexcl = new IncludeExclude(".*x.{10}", ranges + "*\u0100" + ranges + "{6}", null, null);
        CircuitBreaker small = newLimitedBreaker(ByteSizeValue.ofMb(4));
        expectThrows(
            CircuitBreakingException.class,
            () -> inexcl.convertToStringFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, small)
        );
        assertEquals("every reservation is released on failure", 0L, small.getUsed());
        CircuitBreaker roomy = newLimitedBreaker(ByteSizeValue.ofGb(1));
        StringFilter filter = inexcl.convertToStringFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, roomy);
        assertTrue(filter.accept(new BytesRef("x0123456789")));
        assertFalse(
            "excluded: seven class characters after the marker",
            filter.accept(new BytesRef("x\u0100\u0200\u0200\u0200\u0200\u0200\u0200"))
        );
        assertEquals("every reservation is released after the build", 0L, roomy.getUsed());
    }

    /**
     * Both patterns pass the length check and compile within the determinize limit; only the product is huge (it exhausted
     * a 512 MB heap when measured). The breaker must stop the build long before that.
     */
    public void testExcludeProductThatExhaustsTheHeapIsRefused() {
        IncludeExclude inexcl = new IncludeExclude("[ab]{1000}{5}", "(a|b)*b(a|b){10}", null, null);
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(64));
        expectThrows(
            CircuitBreakingException.class,
            () -> inexcl.convertToStringFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, breaker)
        );
        assertEquals("every reservation is released on failure", 0L, breaker.getUsed());
    }

    /**
     * A step with nothing to build hands back its operand: determinizing an exclude that is deterministic as built, or
     * subtracting an exclude that matches nothing. The operand is held by then, so its bytes are reserved once.
     */
    public void testAnAutomatonAStepHandsBackIsHeldOnce() {
        String chain = "x{5000}";
        Automaton chainNfa = new CircuitBreakingRegExp(chain, RegExp.ALL | RegExp.DEPRECATED_COMPLEMENT, 0).toAutomaton(BREAKER, "test");
        assertTrue(chainNfa.isDeterministic());
        long chainBytes = chainNfa.ramBytesUsed();
        for (IncludeExclude inexcl : List.of(new IncludeExclude("a.*", chain, null, null), new IncludeExclude(chain, "#", null, null))) {
            List<Long> reserved = new ArrayList<>();
            CircuitBreaker recording = new NoopCircuitBreaker("test") {
                @Override
                public void addEstimateBytesAndMaybeBreak(long bytes, String label) {
                    reserved.add(bytes);
                }
            };
            inexcl.convertToStringFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, recording);
            assertEquals(1L, reserved.stream().filter(bytes -> bytes == chainBytes).count());
        }
    }

    /** The compiled pattern outlives the build, so the filter reports it for the request-lifetime charge. */
    public void testStringFilterReportsItsRetainedAutomaton() {
        StringFilter regex = new IncludeExclude("a.*", null, null, null).convertToStringFilter(
            DocValueFormat.RAW,
            DEFAULT_MAX_REGEX_LENGTH,
            BREAKER
        );
        assertTrue(regex.ramBytesUsed() > 0);
        StringFilter exact = new IncludeExclude(null, null, new TreeSet<>(Set.of(newBytesRef("a"))), null).convertToStringFilter(
            DocValueFormat.RAW,
            DEFAULT_MAX_REGEX_LENGTH,
            BREAKER
        );
        assertEquals(0L, exact.ramBytesUsed());
    }

    public void testTooComplexRegexIsAClientError() {
        // Exponential state blow-up under determinization, well within the length limit.
        IncludeExclude inexcl = new IncludeExclude("(a|b)*a(a|b){30}", null, null, null);
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> inexcl.convertToStringFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, BREAKER)
        );
        assertThat(e.getMessage(), containsString("too complex to determinize"));
        assertThat(e.getCause(), instanceOf(TooComplexToDeterminizeException.class));
    }

    /** An intersection with a complement written inside one include is a product too, and is charged the same way. */
    public void testIntersectionWithComplementInOnePatternIsCharged() {
        IncludeExclude inexcl = new IncludeExclude("[ab]{200}&~((a|b)*b(a|b){10})", null, null, null);
        CircuitBreaker small = newLimitedBreaker(ByteSizeValue.ofMb(2));
        expectThrows(
            CircuitBreakingException.class,
            () -> inexcl.convertToStringFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, small)
        );
        assertEquals("every reservation is released on failure", 0L, small.getUsed());
    }

    /**
     * Optional copies whose linking work grows with the square of their count are refused before they are built. Sized so
     * that without the check the build would still finish quickly, and the test would fail rather than hang.
     */
    public void testTooMuchConstructionWorkIsAClientError() {
        IncludeExclude inexcl = new IncludeExclude("x{0,20000}", null, null, null);
        CircuitBreaker roomy = newLimitedBreaker(ByteSizeValue.ofGb(1));
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> inexcl.convertToStringFilter(DocValueFormat.RAW, DEFAULT_MAX_REGEX_LENGTH, roomy)
        );
        assertThat(e.getMessage(), containsString("too complex"));
        assertEquals(0L, roomy.getUsed());
    }

    /**
     * Lucene parses nested groups recursively, so a deep pattern overflows the stack while parsing. The pattern must
     * not be compiled when the {@link IncludeExclude} is built (that runs on the coordinator's HTTP thread and on the
     * data nodes' transport threads) and the overflow must surface as a client error, not an {@link Error}.
     */
    public void testDeeplyNestedRegexIsAClientError() {
        int depth = 20_000;
        String regex = "(".repeat(depth) + "a" + ")".repeat(depth);
        IncludeExclude inexcl = new IncludeExclude(regex, null, null, null);
        assertDeepNestingRejected(() -> inexcl.convertToStringFilter(DocValueFormat.RAW, Integer.MAX_VALUE, BREAKER));
        assertDeepNestingRejected(() -> inexcl.convertToOrdinalsFilter(DocValueFormat.RAW, Integer.MAX_VALUE, BREAKER, DO_NOTHING));
        IncludeExclude excl = new IncludeExclude("a", regex, null, null);
        assertDeepNestingRejected(() -> excl.convertToStringFilter(DocValueFormat.RAW, Integer.MAX_VALUE, BREAKER));
    }

    /**
     * Lucene parses a run of character classes iteratively, and the automaton is built by an iterative walk of the left-deep
     * tree it produces, so a long concatenation compiles even on a small stack.
     */
    public void testLongConcatenationRegexCompiles() {
        String regex = "[^a]".repeat(50_000);
        IncludeExclude inexcl = new IncludeExclude(regex, null, null, null);
        AtomicReference<StringFilter> filter = new AtomicReference<>();
        assertNull(onSmallStack(() -> filter.set(inexcl.convertToStringFilter(DocValueFormat.RAW, Integer.MAX_VALUE, BREAKER))));
        assertTrue(filter.get().accept(new BytesRef("b".repeat(50_000))));
        assertFalse(filter.get().accept(new BytesRef("a".repeat(50_000))));
    }

    private static void assertDeepNestingRejected(Runnable compile) {
        Throwable thrown = onSmallStack(compile);
        assertThat(thrown, instanceOf(IllegalArgumentException.class));
        assertThat(thrown.getMessage(), containsString("too deeply nested"));
    }

    /**
     * Runs on a thread with a fixed, small stack so the outcome does not depend on the JVM's default stack size, which
     * differs between platforms (1 MB on x86-64, 2 MB on aarch64). Returns what it threw, or null.
     */
    private static Throwable onSmallStack(Runnable compile) {
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread thread = new Thread(null, () -> {
            try {
                compile.run();
            } catch (Throwable t) {
                thrown.set(t);
            }
        }, "small-stack-regex", 256 * 1024);
        thread.setDaemon(true);
        thread.start();
        try {
            thread.join(TimeValue.timeValueSeconds(30).millis());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
        assertFalse("regex compilation did not finish", thread.isAlive());
        return thrown.get();
    }
}
