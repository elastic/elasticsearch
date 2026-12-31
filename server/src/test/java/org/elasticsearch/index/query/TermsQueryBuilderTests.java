/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.query;

import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.ConstantScoreQuery;
import org.apache.lucene.search.MatchNoDocsQuery;
import org.apache.lucene.search.PointInSetQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermInSetQuery;
import org.apache.lucene.tests.util.RamUsageTester;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchParseException;
import org.elasticsearch.action.get.GetRequest;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.common.ParsingException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.ChildMemoryCircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.BytesStreamOutput;
import org.elasticsearch.common.io.stream.NamedWriteableAwareStreamInput;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.get.GetResult;
import org.elasticsearch.index.mapper.DateFieldMapper;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.indices.TermsLookup;
import org.elasticsearch.lucene.search.cost.TermsQueryCostEstimator;
import org.elasticsearch.test.AbstractQueryTestCase;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentFactory;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentType;
import org.hamcrest.CoreMatchers;
import org.junit.Before;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.either;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class TermsQueryBuilderTests extends AbstractQueryTestCase<TermsQueryBuilder> {
    private List<Object> randomTerms;
    private String termsPath;
    private final AtomicInteger lookupGetCount = new AtomicInteger();
    private List<Object> lookupTermsOverride;
    private BytesReference lookupSourceOverride;

    @Before
    public void randomTerms() {
        List<Object> randomTerms = new ArrayList<>();
        String[] strings = generateRandomStringArray(10, 10, false, true);
        for (String string : strings) {
            randomTerms.add(string);
            if (rarely()) {
                randomTerms.add(null);
            }
        }
        this.randomTerms = randomTerms;
        termsPath = randomAlphaOfLength(10).replace('.', '_');
    }

    @Override
    protected TermsQueryBuilder doCreateTestQueryBuilder() {
        TermsQueryBuilder query;
        // terms query or lookup query
        if (randomBoolean()) {
            // make between 0 and 5 different values of the same type
            String fieldName = randomValueOtherThanMany(
                choice -> choice.equals(GEO_POINT_FIELD_NAME)
                    || choice.equals(BINARY_FIELD_NAME)
                    || choice.equals(GEO_POINT_ALIAS_FIELD_NAME)
                    || choice.equals(INT_RANGE_FIELD_NAME)
                    || choice.equals(DATE_ALIAS_FIELD_NAME)
                    || choice.equals(DATE_RANGE_FIELD_NAME)
                    || choice.equals(DATE_NANOS_FIELD_NAME), // TODO: needs testing for date_nanos type
                AbstractQueryTestCase::getRandomFieldName
            );
            Object[] values = new Object[randomInt(5)];
            for (int i = 0; i < values.length; i++) {
                values[i] = getRandomValueForFieldName(fieldName);
            }
            query = new TermsQueryBuilder(fieldName, values);
        } else {
            // right now the mock service returns us a list of strings
            query = new TermsQueryBuilder(randomBoolean() ? randomAlphaOfLengthBetween(1, 10) : TEXT_FIELD_NAME, randomTermsLookup());
        }
        return query;
    }

    private TermsLookup randomTermsLookup() {
        TermsLookup lookup = new TermsLookup(randomAlphaOfLength(10), randomAlphaOfLength(10), termsPath);
        lookup.routing(randomBoolean() ? randomAlphaOfLength(10) : null);
        return lookup;
    }

    @Override
    protected void doAssertLuceneQuery(TermsQueryBuilder queryBuilder, Query query, SearchExecutionContext context) throws IOException {
        if (queryBuilder.termsLookup() == null && (queryBuilder.values() == null || queryBuilder.values().isEmpty())) {
            assertThat(query, instanceOf(MatchNoDocsQuery.class));
        } else if (queryBuilder.termsLookup() != null && randomTerms.isEmpty()) {
            assertThat(query, instanceOf(MatchNoDocsQuery.class));
        } else {
            assertThat(
                query,
                either(instanceOf(TermInSetQuery.class)).or(instanceOf(PointInSetQuery.class))
                    .or(instanceOf(ConstantScoreQuery.class))
                    .or(instanceOf(MatchNoDocsQuery.class))
            );
            // if (true) throw new IllegalArgumentException(randomTerms.toString());
            if (query instanceof ConstantScoreQuery) {
                assertThat(((ConstantScoreQuery) query).getQuery(), instanceOf(BooleanQuery.class));
            }

            // we only do the check below for string fields (otherwise we'd have to decode the values)
            if (queryBuilder.fieldName().equals(INT_FIELD_NAME)
                || queryBuilder.fieldName().equals(INT_ALIAS_FIELD_NAME)
                || queryBuilder.fieldName().equals(DOUBLE_FIELD_NAME)
                || queryBuilder.fieldName().equals(BOOLEAN_FIELD_NAME)
                || queryBuilder.fieldName().equals(DATE_FIELD_NAME)) {
                return;
            }

            // expected returned terms depending on whether we have a terms query or a terms lookup query
            List<Object> terms;
            if (queryBuilder.termsLookup() != null) {
                terms = randomTerms;
            } else {
                terms = queryBuilder.values();
            }

            String fieldName = expectedFieldName(queryBuilder.fieldName());
            Query expected;
            if (context.getFieldType(fieldName) != null) {
                expected = new TermInSetQuery(
                    fieldName,
                    terms.stream().filter(Objects::nonNull).map(Object::toString).map(BytesRef::new).toList()
                );
            } else {
                expected = Queries.NO_DOCS_INSTANCE;
            }
            assertEquals(expected, query);
        }
    }

    public void testEmptyFieldName() {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new TermsQueryBuilder(null, "term"));
        assertEquals("field name cannot be null.", e.getMessage());
        e = expectThrows(IllegalArgumentException.class, () -> new TermsQueryBuilder("", "term"));
        assertEquals("field name cannot be null.", e.getMessage());
    }

    public void testEmptyTermsLookup() {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new TermsQueryBuilder("field", (TermsLookup) null));
        assertEquals("No value or termsLookup specified for terms query", e.getMessage());
    }

    public void testNullValues() {
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new TermsQueryBuilder("field", (String[]) null));
        assertThat(e.getMessage(), containsString("No value specified for terms query"));
        e = expectThrows(IllegalArgumentException.class, () -> new TermsQueryBuilder("field", (int[]) null));
        assertThat(e.getMessage(), containsString("No value specified for terms query"));
        e = expectThrows(IllegalArgumentException.class, () -> new TermsQueryBuilder("field", (long[]) null));
        assertThat(e.getMessage(), containsString("No value specified for terms query"));
        e = expectThrows(IllegalArgumentException.class, () -> new TermsQueryBuilder("field", (float[]) null));
        assertThat(e.getMessage(), containsString("No value specified for terms query"));
        e = expectThrows(IllegalArgumentException.class, () -> new TermsQueryBuilder("field", (double[]) null));
        assertThat(e.getMessage(), containsString("No value specified for terms query"));
        e = expectThrows(IllegalArgumentException.class, () -> new TermsQueryBuilder("field", (Object[]) null));
        assertThat(e.getMessage(), containsString("No value specified for terms query"));
    }

    public void testBothValuesAndLookupSet() throws IOException {
        String query = """
            {
              "terms": {
                "field": [
                  "blue",
                  "pill"
                ],
                "field_lookup": {
                  "index": "pills",
                  "type": "red",
                  "id": "3",
                  "path": "white rabbit"
                }
              }
            }""";

        ParsingException e = expectThrows(ParsingException.class, () -> parseQuery(query));
        assertThat(e.getMessage(), containsString("[" + TermsQueryBuilder.NAME + "] query does not support more than one field."));
    }

    @Override
    public GetResponse executeGet(GetRequest getRequest) {
        lookupGetCount.incrementAndGet();
        if (lookupSourceOverride != null) {
            return new GetResponse(new GetResult(getRequest.index(), getRequest.id(), 0, 1, 0, true, lookupSourceOverride, null, null));
        }
        List<Object> terms = lookupTermsOverride != null ? lookupTermsOverride : randomTerms;
        String json;
        try {
            XContentBuilder builder = XContentFactory.jsonBuilder().prettyPrint();
            builder.startObject();
            builder.array(termsPath, terms.toArray(Object[]::new));
            builder.endObject();
            json = Strings.toString(builder);
        } catch (IOException ex) {
            throw new ElasticsearchException("boom", ex);
        }
        return new GetResponse(new GetResult(getRequest.index(), getRequest.id(), 0, 1, 0, true, new BytesArray(json), null, null));
    }

    public void testNumeric() throws IOException {
        {
            TermsQueryBuilder builder = new TermsQueryBuilder("foo", new int[] { 1, 3, 4 });
            TermsQueryBuilder copy = (TermsQueryBuilder) assertSerialization(builder);
            List<Object> values = copy.values();
            assertEquals(Arrays.asList(1, 3, 4), values);
        }
        {
            TermsQueryBuilder builder = new TermsQueryBuilder("foo", new double[] { 1, 3, 4 });
            TermsQueryBuilder copy = (TermsQueryBuilder) assertSerialization(builder);
            List<Object> values = copy.values();
            assertEquals(Arrays.asList(1d, 3d, 4d), values);
        }
        {
            TermsQueryBuilder builder = new TermsQueryBuilder("foo", new float[] { 1, 3, 4 });
            TermsQueryBuilder copy = (TermsQueryBuilder) assertSerialization(builder);
            List<Object> values = copy.values();
            assertEquals(Arrays.asList(1f, 3f, 4f), values);
        }
        {
            TermsQueryBuilder builder = new TermsQueryBuilder("foo", new long[] { 1, 3, 4 });
            TermsQueryBuilder copy = (TermsQueryBuilder) assertSerialization(builder);
            List<Object> values = copy.values();
            assertEquals(Arrays.asList(1L, 3L, 4L), values);
        }
    }

    public void testTermsQueryWithMultipleFields() throws IOException {
        String query = Strings.toString(
            XContentFactory.jsonBuilder().startObject().startObject("terms").array("foo", 123).array("bar", 456).endObject().endObject()
        );
        ParsingException e = expectThrows(ParsingException.class, () -> parseQuery(query));
        assertEquals("[" + TermsQueryBuilder.NAME + "] query does not support multiple fields", e.getMessage());
    }

    public void testFromJson() throws IOException {
        String json = """
            {
              "terms" : {
                "user" : [ "kimchy", "elasticsearch" ],
                "boost" : 1.0
              }
            }""";

        TermsQueryBuilder parsed = (TermsQueryBuilder) parseQuery(json);
        checkGeneratedJson(json, parsed);
        assertEquals(json, 2, parsed.values().size());
    }

    @Override
    public void testMustRewrite() throws IOException {
        TermsQueryBuilder termsQueryBuilder = new TermsQueryBuilder(TEXT_FIELD_NAME, randomTermsLookup());
        UnsupportedOperationException e = expectThrows(
            UnsupportedOperationException.class,
            () -> termsQueryBuilder.toQuery(createSearchExecutionContext())
        );
        assertEquals("query must be rewritten first", e.getMessage());

        // terms lookup removes null values
        List<Object> nonNullTerms = randomTerms.stream().filter(Objects::nonNull).toList();
        QueryBuilder expected;
        if (nonNullTerms.isEmpty()) {
            expected = new MatchNoneQueryBuilder();
        } else {
            expected = new TermsQueryBuilder(TEXT_FIELD_NAME, nonNullTerms);
        }
        assertEquals(expected, rewriteAndFetch(termsQueryBuilder, createSearchExecutionContext()));
    }

    public void testIdenticalTermsLookupsAreFetchedOnce() throws IOException {
        // Several clauses referencing the same document (same index, id, path and routing) must resolve the lookup with a
        // single get request, rather than one fetch per clause.
        TermsLookup lookup = new TermsLookup("lookup_index", "1", termsPath);
        BoolQueryBuilder query = new BoolQueryBuilder();
        int clauses = randomIntBetween(2, 8);
        for (int i = 0; i < clauses; i++) {
            query.should(new TermsQueryBuilder(TEXT_FIELD_NAME, lookup));
        }
        lookupGetCount.set(0);
        rewriteAndFetch(query, createSearchExecutionContext());
        assertEquals("identical terms lookups must be fetched once", 1, lookupGetCount.get());

        // Lookups that differ (here by id) are resolved independently.
        BoolQueryBuilder distinctLookups = new BoolQueryBuilder().should(
            new TermsQueryBuilder(TEXT_FIELD_NAME, new TermsLookup("lookup_index", "1", termsPath))
        ).should(new TermsQueryBuilder(TEXT_FIELD_NAME, new TermsLookup("lookup_index", "2", termsPath)));
        lookupGetCount.set(0);
        rewriteAndFetch(distinctLookups, createSearchExecutionContext());
        assertEquals("distinct terms lookups must be fetched separately", 2, lookupGetCount.get());
    }

    public void testTermsLookupExceedingMaxTermsCountIsRejectedDuringRewrite() {
        // A lookup that resolves to more values than index.max_terms_count must be rejected while it is resolved on the
        // coordinating node, before the values are expanded across clauses and serialized to the data nodes.
        int maxTermsCount = IndexSettings.MAX_TERMS_COUNT_SETTING.get(Settings.EMPTY);
        List<Object> tooManyTerms = new ArrayList<>(maxTermsCount + 1);
        for (int i = 0; i <= maxTermsCount; i++) {
            tooManyTerms.add(i);
        }
        lookupTermsOverride = tooManyTerms;

        TermsQueryBuilder query = new TermsQueryBuilder(TEXT_FIELD_NAME, randomTermsLookup());
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> rewriteAndFetch(query, createQueryRewriteContext())
        );
        assertThat(e.getMessage(), containsString("The number of terms [" + (maxTermsCount + 1) + "]"));
        assertThat(e.getMessage(), containsString("exceeded the allowed maximum of [" + maxTermsCount + "]"));
        assertThat(e.getMessage(), containsString(IndexSettings.MAX_TERMS_COUNT_SETTING.getKey()));
    }

    /**
     * A lookup that holds more values than index.max_terms_count keeps none of the values over the limit while it is read, and still
     * reports how many values it holds.
     */
    public void testTermsLookupFarOverMaxTermsCountReportsItsNumberOfTerms() {
        int maxTermsCount = IndexSettings.MAX_TERMS_COUNT_SETTING.get(Settings.EMPTY);
        int termsCount = maxTermsCount * between(2, 4) + between(0, 100);
        List<Object> tooManyTerms = new ArrayList<>(termsCount);
        for (int i = 0; i < termsCount; i++) {
            tooManyTerms.add(i);
        }
        lookupTermsOverride = tooManyTerms;

        TermsQueryBuilder query = new TermsQueryBuilder(TEXT_FIELD_NAME, randomTermsLookup());
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> rewriteAndFetch(query, createQueryRewriteContext())
        );
        assertThat(e.getMessage(), containsString("The number of terms [" + termsCount + "]"));
        assertThat(e.getMessage(), containsString("exceeded the allowed maximum of [" + maxTermsCount + "]"));
    }

    /**
     * Once a lookup fails the rewrite, the documents of the lookups that have not started are not fetched. Every lookup here fails, so
     * at most the {@link QueryRewriteContext#MAX_CONCURRENT_FETCHES} that start together are fetched.
     */
    public void testTermsLookupsAfterAFailedLookupAreNotFetched() {
        int maxTermsCount = IndexSettings.MAX_TERMS_COUNT_SETTING.get(Settings.EMPTY);
        List<Object> tooManyTerms = new ArrayList<>(maxTermsCount + 1);
        for (int i = 0; i <= maxTermsCount; i++) {
            tooManyTerms.add(i);
        }
        lookupTermsOverride = tooManyTerms;

        lookupGetCount.set(0);
        int lookups = between(QueryRewriteContext.MAX_CONCURRENT_FETCHES + 1, 2 * QueryRewriteContext.MAX_CONCURRENT_FETCHES);
        expectThrows(IllegalArgumentException.class, () -> rewriteAndFetch(distinctTermsLookups(lookups), createQueryRewriteContext()));
        assertThat(lookupGetCount.get(), lessThanOrEqualTo(QueryRewriteContext.MAX_CONCURRENT_FETCHES));
    }

    /**
     * The values of every lookup of a request are in its rewritten query, so each lookup adds its values to what the rewrite has
     * reserved, and all of it is released once the rewrite is done and nothing else holds the reservation.
     */
    public void testTermsLookupValuesAreReserved() {
        lookupTermsOverride = randomLookupTerms();
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(100));
        long bytesPerLookup = reservedBy(distinctTermsLookups(1), breaker);
        assertThat(bytesPerLookup, greaterThan(0L));

        int lookups = between(2, 8);
        assertThat(reservedBy(distinctTermsLookups(lookups), breaker), equalTo(lookups * bytesPerLookup));

        // clauses that share a lookup share its values
        BoolQueryBuilder sameLookup = new BoolQueryBuilder();
        TermsLookup lookup = new TermsLookup("lookup_index", "1", termsPath);
        for (int i = between(2, 8); i > 0; i--) {
            sameLookup.should(new TermsQueryBuilder(TEXT_FIELD_NAME, lookup));
        }
        assertThat(reservedBy(sameLookup, breaker), equalTo(bytesPerLookup));
    }

    /**
     * A request whose lookups resolve more values than the breaker has room for fails with the lookup that goes over the limit, and
     * the lookups that have not started by then are not fetched.
     */
    public void testTermsLookupValuesOverTheBreakerLimitFailTheRewrite() {
        lookupTermsOverride = randomLookupTerms();
        long bytesPerLookup = reservedBy(distinctTermsLookups(1), newLimitedBreaker(ByteSizeValue.ofMb(100)));
        int lookupsThatFit = between(1, 4);
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofBytes(lookupsThatFit * bytesPerLookup + between(0, 10)));
        QueryRewriteContext context = createQueryRewriteContext();
        context.setLookupReservation(new LookupReservation(breaker));

        lookupGetCount.set(0);
        // the lookups that start together, and one more for each lookup that fits
        int mostFetched = QueryRewriteContext.MAX_CONCURRENT_FETCHES + lookupsThatFit;
        expectThrows(CircuitBreakingException.class, () -> rewriteAndFetch(distinctTermsLookups(mostFetched + between(1, 4)), context));
        assertThat(lookupGetCount.get(), lessThanOrEqualTo(mostFetched));
        assertThat(breaker.getUsed(), equalTo(0L));

        // and a request within the limit passes it. It has a reservation of its own, since lookups of the failed request can still be
        // completing, and would charge a reservation that this request holds.
        QueryRewriteContext withinLimit = createQueryRewriteContext();
        withinLimit.setLookupReservation(new LookupReservation(breaker));
        assertThat(rewriteAndFetch(distinctTermsLookups(lookupsThatFit), withinLimit), instanceOf(BoolQueryBuilder.class));
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testTermsLookupWithoutReservation() {
        lookupTermsOverride = randomLookupTerms();
        QueryRewriteContext context = createQueryRewriteContext();
        assertNull(context.lookupReservation());
        assertThat(rewriteAndFetch(distinctTermsLookups(between(1, 8)), context), instanceOf(BoolQueryBuilder.class));
    }

    /**
     * A lookup is charged for its values while it reads them, so one whose document holds more values than the breaker has room for
     * stops at the chunk that goes over the breaker's limit, without reading the rest.
     */
    public void testLookupValuesTripTheBreakerWhileTheyAreRead() throws IOException {
        long chunk = TermsQueryBuilder.LookupValues.CHARGE_CHUNK_BYTES;
        int valueLength = between(500, 1000);
        // a value takes at least a byte per character, so these take at least six chunks
        List<Object> lookupValues = new ArrayList<>();
        for (long chars = 0; chars < 6 * chunk; chars += valueLength) {
            lookupValues.add(randomAlphaOfLength(valueLength));
        }
        BytesReference source = lookupSource(lookupValues);
        long limit = randomLongBetween(chunk, 3 * chunk);
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofBytes(limit));
        LookupReservation reservation = new LookupReservation(breaker);
        TermsQueryBuilder.LookupValues values = new TermsQueryBuilder.LookupValues(Integer.MAX_VALUE, reservation);
        try (Releasable ignored = reservation.hold()) {
            expectThrows(CircuitBreakingException.class, () -> TermsQueryBuilder.readLookupValues(source, termsPath, values));
            assertThat(values.list().size(), lessThan(lookupValues.size()));
            // it stopped within two chunks past the breaker's limit
            List<Object> read = values.list();
            assertThat(
                TermsQueryBuilder.BinaryValues.ramBytesUsed(read) + TermsQueryBuilder.BinaryValues.serializedBytes(read),
                lessThan(limit + 2 * chunk)
            );
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * What a lookup charges for its values, a chunk at a time while it reads them and the rest once it has read them all, adds up to
     * what the values and their serialized copy take.
     */
    public void testLookupValuesAreChargedWhatTheyTake() throws IOException {
        long chunk = TermsQueryBuilder.LookupValues.CHARGE_CHUNK_BYTES;
        List<Object> fewValues = randomList(0, 100, TermsQueryBuilderTests::randomLookupValue);
        // a value takes at least a byte per character, so these take at least three chunks
        int manyValuesCount = Math.toIntExact(3 * chunk / 1000);
        List<Object> manyValues = randomList(manyValuesCount, manyValuesCount, () -> randomAlphaOfLength(between(1000, 2000)));
        for (List<Object> lookupValues : List.of(fewValues, manyValues)) {
            BytesReference source = lookupSource(lookupValues);
            CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(100));
            LookupReservation reservation = new LookupReservation(breaker);
            TermsQueryBuilder.LookupValues values = new TermsQueryBuilder.LookupValues(Integer.MAX_VALUE, reservation);
            try (Releasable ignored = reservation.hold()) {
                assertEquals(lookupValues.size(), TermsQueryBuilder.readLookupValues(source, termsPath, values));
                List<Object> read = values.list();
                assertThat(
                    breaker.getUsed(),
                    equalTo(TermsQueryBuilder.BinaryValues.ramBytesUsed(read) + TermsQueryBuilder.BinaryValues.serializedBytes(read))
                );
            }
            assertThat(breaker.getUsed(), equalTo(0L));
        }
    }

    /**
     * What a lookup charges for the serialized copy of its values is what serializing them writes.
     */
    public void testSerializedBytesAreWhatSerializingTheValuesWrites() throws IOException {
        List<Object> values = randomList(0, 200, TermsQueryBuilderTests::randomLookupValue);
        assertEquals(
            TermsQueryBuilder.BinaryValues.serialize(values, true).length(),
            TermsQueryBuilder.BinaryValues.serializedBytes(values)
        );

        // a BigDecimal cannot be serialized, so it has no part in the copy
        assertEquals(
            TermsQueryBuilder.BinaryValues.serializedBytes(List.of()),
            TermsQueryBuilder.BinaryValues.serializedBytes(List.<Object>of(BigDecimal.valueOf(randomDouble())))
        );
    }

    /**
     * Values a lookup resolved are charged to the reservation of the rewrite for every copy of them written, such as one for each clause
     * that has them in a request, while values read from a stream or given inline are not charged for their copies.
     */
    public void testLookupValuesAreChargedForEveryCopyWritten() throws IOException {
        lookupTermsOverride = randomLookupTerms();
        CircuitBreaker breaker = newLimitedBreaker(ByteSizeValue.ofMb(100));
        LookupReservation reservation = new LookupReservation(breaker);
        QueryRewriteContext context = createQueryRewriteContext();
        context.setLookupReservation(reservation);
        try (Releasable ignored = reservation.hold()) {
            QueryBuilder lookup = new TermsQueryBuilder(TEXT_FIELD_NAME, new TermsLookup("lookup_index", "1", termsPath));
            QueryBuilder rewritten = rewriteAndFetch(lookup, context);
            assertThat(rewritten, instanceOf(TermsQueryBuilder.class));
            long afterRewrite = breaker.getUsed();
            writeCopy(rewritten);
            long chargedPerCopy = breaker.getUsed() - afterRewrite;
            assertThat(chargedPerCopy, greaterThan(0L));
            int copies = between(2, 5);
            for (int i = 1; i < copies; i++) {
                writeCopy(rewritten);
            }
            assertThat(breaker.getUsed() - afterRewrite, equalTo(copies * chargedPerCopy));

            QueryBuilder readFromStream = copyQuery((TermsQueryBuilder) rewritten);
            long beforeUnchargedCopies = breaker.getUsed();
            writeCopy(readFromStream);
            writeCopy(new TermsQueryBuilder(TEXT_FIELD_NAME, randomLookupTerms()));
            assertThat("values read from a stream or given inline are not charged", breaker.getUsed(), equalTo(beforeUnchargedCopies));
        }
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    /**
     * A string is charged for the bytes that Java keeps its characters in: one a character when they are all Latin-1, and two
     * otherwise.
     */
    public void testStringValuesAreChargedForHowJavaKeepsThem() {
        int length = between(1, 200);
        String latin1 = randomAlphaOfLength(length - 1) + (char) between(0x80, 0xFF);
        String utf16 = randomAlphaOfLength(length - 1) + (char) between(0x100, 0xD7FF);
        long stringSize = RamUsageEstimator.shallowSizeOfInstance(String.class);
        assertEquals(
            stringSize + RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + length),
            TermsQueryBuilder.BinaryValues.valueRamBytesUsed(latin1)
        );
        assertEquals(
            stringSize + RamUsageEstimator.alignObjectSize(RamUsageEstimator.NUM_BYTES_ARRAY_HEADER + 2L * length),
            TermsQueryBuilder.BinaryValues.valueRamBytesUsed(utf16)
        );
    }

    /**
     * The values that a lookup reads straight from the source of a document are those that are extracted from the parsed source.
     */
    public void testReadLookupValuesMatchesValuesExtractedFromParsedSource() throws IOException {
        for (int i = scaledRandomIntBetween(10, 100); i > 0; i--) {
            XContentType xContentType = randomFrom(XContentType.values());
            BytesReference source;
            try (XContentBuilder builder = XContentFactory.contentBuilder(xContentType)) {
                source = BytesReference.bytes(builder.map(randomLookupSource(between(0, 3))));
            }
            Map<String, Object> parsedSource = XContentHelper.convertToMap(source, false, xContentType).v2();

            for (String path : LOOKUP_PATHS) {
                String reason = "path [" + path + "] of " + parsedSource;
                List<Object> expected = XContentMapValues.extractRawValues(path, parsedSource);

                TermsQueryBuilder.LookupValues values = new TermsQueryBuilder.LookupValues(Integer.MAX_VALUE, null);
                int count = TermsQueryBuilder.readLookupValues(source, path, values);
                assertEquals(reason, expected.size(), count);
                assertThat(reason, comparable(values.list()), containsInAnyOrder(comparable(expected).toArray()));

                // no more values than the limit are kept, and all of them are counted
                int limit = between(0, expected.size());
                TermsQueryBuilder.LookupValues limitedValues = new TermsQueryBuilder.LookupValues(limit, null);
                assertEquals(reason, expected.size(), TermsQueryBuilder.readLookupValues(source, path, limitedValues));
                assertEquals(reason, limit, limitedValues.list().size());
                List<Object> remaining = comparable(expected);
                for (Object value : comparable(limitedValues.list())) {
                    assertTrue(reason, remaining.remove(value));
                }
            }
        }
    }

    public void testReadLookupValues() throws IOException {
        BytesReference source = new BytesArray("""
            {
              "skipped": { "a": [ "no" ], "a.b": "no" },
              "a": [ 1, [ "two", [ 3.5 ] ], null, { "b": [ true, { "c": 4 } ], "a": 5, "b.c": [ 6 ] }, [ { "b": 7 } ] ],
              "a.b": [ 8, { "c": 9, "d": 10 } ],
              "a.b.c": 11,
              "a.b.c.d": 12
            }""");
        assertThat(readLookupValues(source, "a"), containsInAnyOrder(1, "two", 3.5));
        assertThat(readLookupValues(source, "a.b"), containsInAnyOrder(true, 7, 8));
        assertThat(readLookupValues(source, "a.b.c"), containsInAnyOrder(4, 6, 9, 11));
        assertThat(readLookupValues(source, "a.b.c.d"), containsInAnyOrder(12));
        assertThat(readLookupValues(source, "skipped.a"), containsInAnyOrder("no"));
        assertThat(readLookupValues(source, "skipped.a.b"), containsInAnyOrder("no"));
        assertThat(readLookupValues(source, "skipped"), empty());
        assertThat(readLookupValues(source, "b"), empty());
        assertThat(readLookupValues(source, "a.a"), containsInAnyOrder(5));
        assertThat(readLookupValues(source, "."), empty());
    }

    private static List<Object> readLookupValues(BytesReference source, String path) throws IOException {
        TermsQueryBuilder.LookupValues values = new TermsQueryBuilder.LookupValues(Integer.MAX_VALUE, null);
        int count = TermsQueryBuilder.readLookupValues(source, path, values);
        assertEquals(values.list().size(), count);
        assertEquals(
            XContentMapValues.extractRawValues(path, XContentHelper.convertToMap(source, false, XContentType.JSON).v2()).size(),
            count
        );
        return values.list();
    }

    private static final List<String> LOOKUP_SOURCE_FIELDS = List.of("a", "b", "c", "a.b", "b.c", "a.b.c", "a.c", "d", "");

    private static final List<String> LOOKUP_PATHS = List.of(
        "a",
        "b",
        "c",
        "a.b",
        "b.c",
        "a.c",
        "a.b.c",
        "a.b.c.d",
        "d.a",
        "",
        ".",
        "a..b"
    );

    /**
     * A source whose fields are named after one or more elements of {@link #LOOKUP_PATHS}, nested in objects and arrays.
     */
    private static Map<String, Object> randomLookupSource(int depth) {
        Map<String, Object> source = new HashMap<>();
        for (String field : randomSubsetOf(LOOKUP_SOURCE_FIELDS)) {
            source.put(field, randomLookupSourceValue(depth));
        }
        return source;
    }

    private static Object randomLookupSourceValue(int depth) {
        return switch (depth == 0 ? between(0, 6) : between(0, 9)) {
            case 0 -> randomAlphaOfLengthBetween(0, 10);
            case 1 -> randomInt();
            case 2 -> randomLong();
            case 3 -> randomDouble();
            case 4 -> randomBoolean();
            case 5 -> randomByteArrayOfLength(between(0, 10));
            case 6 -> null;
            case 7, 8 -> randomList(0, 5, () -> randomLookupSourceValue(depth - 1));
            case 9 -> randomLookupSource(depth - 1);
            default -> throw new AssertionError();
        };
    }

    /**
     * Wraps the binary values of {@code values}, which do not compare by their content.
     */
    private static List<Object> comparable(List<Object> values) {
        List<Object> comparable = new ArrayList<>(values.size());
        for (Object value : values) {
            comparable.add(value instanceof byte[] bytes ? new BytesArray(bytes) : value);
        }
        return comparable;
    }

    private List<Object> randomLookupTerms() {
        return new ArrayList<>(Arrays.asList(generateRandomStringArray(100, 10, false, false)));
    }

    /**
     * The source of a lookup document that holds {@code values} at {@link #termsPath}.
     */
    private BytesReference lookupSource(List<Object> values) throws IOException {
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            return BytesReference.bytes(builder.startObject().array(termsPath, values.toArray()).endObject());
        }
    }

    /**
     * A value of one of the types that a lookup reads from a document, with strings of every width.
     */
    private static Object randomLookupValue() {
        return switch (between(0, 11)) {
            case 0 -> randomAlphaOfLengthBetween(0, 200);
            case 1 -> randomRealisticUnicodeOfLengthBetween(0, 200);
            case 2 -> String.valueOf((char) between(0x4E00, 0x9FFF)).repeat(between(1, 60));
            case 3 -> new String(Character.toChars(0x1F600 + between(0, 0x3F))).repeat(between(1, 30));
            case 4 -> randomInt();
            case 5 -> randomLong();
            case 6 -> randomFloat();
            case 7 -> randomDouble();
            case 8 -> randomBoolean();
            case 9 -> randomByteArrayOfLength(between(0, 200));
            case 10 -> BigInteger.valueOf(randomLong()).multiply(BigInteger.TEN.pow(between(1, 20)));
            // Latin-1, but not ASCII
            case 11 -> randomAlphaOfLengthBetween(0, 100) + (char) between(0xA0, 0xFF) + randomAlphaOfLengthBetween(0, 100);
            default -> throw new AssertionError();
        };
    }

    /**
     * A query of {@code lookups} clauses that each look up a document of their own.
     */
    private BoolQueryBuilder distinctTermsLookups(int lookups) {
        BoolQueryBuilder query = new BoolQueryBuilder();
        for (int i = 0; i < lookups; i++) {
            query.should(new TermsQueryBuilder(TEXT_FIELD_NAME, new TermsLookup("lookup_index", Integer.toString(i), termsPath)));
        }
        return query;
    }

    /**
     * Rewrites {@code query} and returns the bytes that its lookups reserved, which stay reserved for as long as something holds the
     * reservation of the rewrite.
     */
    private long reservedBy(QueryBuilder query, CircuitBreaker breaker) {
        LookupReservation reservation = new LookupReservation(breaker);
        QueryRewriteContext context = createQueryRewriteContext();
        context.setLookupReservation(reservation);
        long reserved;
        try (Releasable ignored = reservation.hold()) {
            rewriteAndFetch(query, context);
            reserved = breaker.getUsed();
        }
        assertThat(breaker.getUsed(), equalTo(0L));
        return reserved;
    }

    private static void writeCopy(QueryBuilder query) throws IOException {
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            query.writeTo(out);
        }
    }

    public void testGeo() throws Exception {
        TermsQueryBuilder query = new TermsQueryBuilder(GEO_POINT_FIELD_NAME, "2,3");
        SearchExecutionContext context = createSearchExecutionContext();
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> query.toQuery(context));
        assertEquals(
            "Geometry fields do not support exact searching, use dedicated geometry queries instead: [mapped_geo_point]",
            e.getMessage()
        );
    }

    public void testSerializationFailsUnlessFetched() throws IOException {
        QueryBuilder builder = new TermsQueryBuilder(TEXT_FIELD_NAME, randomTermsLookup());
        QueryBuilder termsQueryBuilder = Rewriteable.rewrite(builder, createSearchExecutionContext());
        IllegalStateException ise = expectThrows(IllegalStateException.class, () -> termsQueryBuilder.writeTo(new BytesStreamOutput(10)));
        assertEquals(ise.getMessage(), "supplier must be null, can't serialize suppliers, missing a rewriteAndFetch?");
        builder = rewriteAndFetch(builder, createSearchExecutionContext());
        builder.writeTo(new BytesStreamOutput(10));
    }

    public void testRewriteIndexQueryToMatchNone() throws IOException {
        TermsQueryBuilder query = new TermsQueryBuilder("_index", "does_not_exist", "also_does_not_exist");
        for (QueryRewriteContext context : new QueryRewriteContext[] { createSearchExecutionContext(), createQueryRewriteContext() }) {
            QueryBuilder rewritten = query.rewrite(context);
            assertThat(rewritten, instanceOf(MatchNoneQueryBuilder.class));
        }
    }

    public void testRewriteIndexQueryToNotMatchNone() throws IOException {
        // At least one name is good
        TermsQueryBuilder query = new TermsQueryBuilder("_index", "does_not_exist", getIndex().getName());
        for (QueryRewriteContext context : new QueryRewriteContext[] { createSearchExecutionContext(), createQueryRewriteContext() }) {
            QueryBuilder rewritten = query.rewrite(context);
            assertThat(rewritten, instanceOf(MatchAllQueryBuilder.class));
        }
    }

    public void testLongTerm() throws IOException {
        String longTerm = "a".repeat(IndexWriter.MAX_TERM_LENGTH + 1);
        Exception e = expectThrows(IllegalArgumentException.class, () -> parseQuery(String.format(Locale.getDefault(), """
            { "terms" : { "foo" : [ "q", "%s" ] } }""", longTerm)));
        assertThat(e.getMessage(), containsString("term starting with [aaaaa"));
    }

    public void testCoordinatorTierRewriteToMatchAll() throws IOException {
        QueryBuilder query = new TermsQueryBuilder("_tier", "data_frozen");
        final String timestampFieldName = "@timestamp";
        long minTimestamp = 1685714000000L;
        long maxTimestamp = 1685715000000L;
        final CoordinatorRewriteContext coordinatorRewriteContext = createCoordinatorRewriteContext(
            new DateFieldMapper.DateFieldType(timestampFieldName),
            minTimestamp,
            maxTimestamp,
            "data_frozen"
        );

        QueryBuilder rewritten = query.rewrite(coordinatorRewriteContext);
        assertThat(rewritten, CoreMatchers.instanceOf(MatchAllQueryBuilder.class));
    }

    public void testCoordinatorTierRewriteToMatchNone() throws IOException {
        QueryBuilder query = QueryBuilders.boolQuery().mustNot(new TermsQueryBuilder("_tier", "data_frozen"));
        final String timestampFieldName = "@timestamp";
        long minTimestamp = 1685714000000L;
        long maxTimestamp = 1685715000000L;
        final CoordinatorRewriteContext coordinatorRewriteContext = createCoordinatorRewriteContext(
            new DateFieldMapper.DateFieldType(timestampFieldName),
            minTimestamp,
            maxTimestamp,
            "data_frozen"
        );

        QueryBuilder rewritten = query.rewrite(coordinatorRewriteContext);
        assertThat(rewritten, CoreMatchers.instanceOf(MatchNoneQueryBuilder.class));
    }

    public void testFieldTypeTermsQueryPreChargesBreaker() throws IOException {
        List<String> values = List.of("a", "b", "c");
        for (String field : List.of(KEYWORD_FIELD_NAME, IdFieldMapper.NAME)) {
            CircuitBreaker cb = createCircuitBreakerService();
            SearchExecutionContext context = new SearchExecutionContext(createSearchExecutionContext(), cb);
            long before = cb.getUsed();
            try {
                MappedFieldType fieldType = context.getFieldType(field);
                Query query = fieldType.termsQuery(values, context);
                long expected = new TermsQueryCostEstimator(((TermInSetQuery) query).ramBytesUsed()).estimate();
                assertEquals(field, expected, cb.getUsed() - before);
                assertEquals(field, expected, context.getQueryConstructionMemoryUsed());
                assertTrue(field, context.isQueryMemoryPreCharged(query));

                fieldType.termsQuery(values, null);
                assertEquals("without a context nothing is charged for " + field, expected, cb.getUsed() - before);
            } finally {
                context.releaseQueryConstructionMemory();
            }
            assertEquals(field, before, cb.getUsed());
        }
    }

    public void testTermsQueryNotChargedTwice() throws IOException {
        CircuitBreaker cb = createCircuitBreakerService();
        SearchExecutionContext context = new SearchExecutionContext(createSearchExecutionContext(), cb);
        try {
            long before = cb.getUsed();
            Query query = new TermsQueryBuilder(KEYWORD_FIELD_NAME, "a", "b", "c").toQuery(context);
            long expected = new TermsQueryCostEstimator(((TermInSetQuery) query).ramBytesUsed()).estimate();
            assertEquals("the clause visitor must skip the pre-charged query", expected, cb.getUsed() - before);
        } finally {
            context.releaseQueryConstructionMemory();
        }
    }

    /**
     * With the batched query phase, every shard search on a data node builds its query from the same deserialized builder. The heap the
     * decoded terms take beyond their serialized size is charged once, while any of those shard contexts is open.
     */
    public void testDeserializedTermsChargedOncePerCopy() throws IOException {
        TermsQueryBuilder original = new TermsQueryBuilder(KEYWORD_FIELD_NAME, randomTermsList(5_000));
        assertEquals("terms parsed on this node are not charged", 0L, original.getValues().decodedBytesOverWire());
        TermsQueryBuilder deserialized = copyQuery(original);
        long decodedBytes = deserialized.getValues().decodedBytesOverWire();
        assertThat(decodedBytes, greaterThan(0L));

        CircuitBreaker cb = createCircuitBreakerService();
        SearchExecutionContext firstShard = new SearchExecutionContext(createSearchExecutionContext(), cb);
        SearchExecutionContext secondShard = new SearchExecutionContext(createSearchExecutionContext(), cb);
        SearchExecutionContext parsedShard = new SearchExecutionContext(createSearchExecutionContext(), cb);
        long before = cb.getUsed();
        try {
            original.toQuery(parsedShard);
            assertFalse("parsed terms register no shared charge", parsedShard.hasQueryConstructionReleasables());

            deserialized.toQuery(firstShard);
            assertTrue("deserialized terms register a shared charge", firstShard.hasQueryConstructionReleasables());
            long firstShardQuery = firstShard.getQueryConstructionMemoryUsed();
            long parsedShardQuery = parsedShard.getQueryConstructionMemoryUsed();
            assertEquals(decodedBytes + firstShardQuery + parsedShardQuery, cb.getUsed() - before);

            deserialized.toQuery(secondShard);
            assertTrue("every context using the copy registers its own release", secondShard.hasQueryConstructionReleasables());
            long secondShardQuery = secondShard.getQueryConstructionMemoryUsed();
            assertEquals(
                "the shared copy is charged once",
                decodedBytes + firstShardQuery + secondShardQuery + parsedShardQuery,
                cb.getUsed() - before
            );

            firstShard.releaseQueryConstructionMemory();
            assertFalse("release drops the context's shared charge", firstShard.hasQueryConstructionReleasables());
            assertEquals(
                "still charged while a context uses it",
                decodedBytes + secondShardQuery + parsedShardQuery,
                cb.getUsed() - before
            );
        } finally {
            firstShard.releaseQueryConstructionMemory();
            secondShard.releaseQueryConstructionMemory();
            parsedShard.releaseQueryConstructionMemory();
        }
        assertEquals(before, cb.getUsed());
    }

    /**
     * Terms read from a stream that charges what they decode to, as a node's inbound transport requests do, are charged there once and
     * not again when a shard builds its query, as long as the stream holds the charge. Once it is released, for instance when a scroll
     * keeps the request after it responded, the query charges them again.
     */
    public void testTermsChargedOnReadAreChargedForTheQueryOnlyOnceReleased() throws IOException {
        TermsQueryBuilder original = new TermsQueryBuilder(KEYWORD_FIELD_NAME, randomTermsList(5_000));
        Map<String, Long> chargedOnRead = new HashMap<>();
        AtomicBoolean held = new AtomicBoolean(true);
        TermsQueryBuilder deserialized;
        try (BytesStreamOutput out = new BytesStreamOutput()) {
            out.writeNamedWriteable(original);
            // Stands in for the stream a node reads a transport request from, which charges the request breaker until it responds
            try (StreamInput in = new NamedWriteableAwareStreamInput(out.bytes().streamInput(), namedWriteableRegistry()) {
                @Override
                public BooleanSupplier chargeDecodedBytes(long bytes, String label) {
                    chargedOnRead.merge(label, bytes, Long::sum);
                    return held::get;
                }
            }) {
                deserialized = (TermsQueryBuilder) in.readNamedWriteable(QueryBuilder.class);
            }
        }
        long decodedBytes = deserialized.getValues().decodedBytesOverWire();
        assertThat(decodedBytes, greaterThan(0L));
        assertEquals(Map.of(ChildMemoryCircuitBreaker.CATEGORY_TERMS, decodedBytes), chargedOnRead);

        CircuitBreaker cb = createCircuitBreakerService();
        long before = cb.getUsed();
        SearchExecutionContext whileHeld = new SearchExecutionContext(createSearchExecutionContext(), cb);
        try {
            deserialized.toQuery(whileHeld);
            assertFalse("terms charged on read register no shared charge", whileHeld.hasQueryConstructionReleasables());
            assertEquals(whileHeld.getQueryConstructionMemoryUsed(), cb.getUsed() - before);
        } finally {
            whileHeld.releaseQueryConstructionMemory();
        }
        assertEquals(before, cb.getUsed());

        held.set(false);
        SearchExecutionContext afterRelease = new SearchExecutionContext(createSearchExecutionContext(), cb);
        try {
            deserialized.toQuery(afterRelease);
            assertTrue("released terms are charged by the query again", afterRelease.hasQueryConstructionReleasables());
            assertEquals(decodedBytes + afterRelease.getQueryConstructionMemoryUsed(), cb.getUsed() - before);
        } finally {
            afterRelease.releaseQueryConstructionMemory();
        }
        assertEquals(before, cb.getUsed());
    }

    public void testDeserializedTermsTripBreaker() throws IOException {
        TermsQueryBuilder deserialized = copyQuery(new TermsQueryBuilder(KEYWORD_FIELD_NAME, randomTermsList(5_000)));
        long decodedBytes = deserialized.getValues().decodedBytesOverWire();

        CircuitBreaker small = createCircuitBreakerService(Long.toString(decodedBytes / 2) + "b");
        SearchExecutionContext tripped = new SearchExecutionContext(createSearchExecutionContext(), small);
        try {
            expectThrows(CircuitBreakingException.class, () -> deserialized.toQuery(tripped));
        } finally {
            tripped.releaseQueryConstructionMemory();
        }
        assertEquals(0L, small.getUsed());

        CircuitBreaker cb = createCircuitBreakerService();
        SearchExecutionContext context = new SearchExecutionContext(createSearchExecutionContext(), cb);
        long before = cb.getUsed();
        try {
            deserialized.toQuery(context);
            assertEquals(
                "a failed charge must not count as held",
                decodedBytes + context.getQueryConstructionMemoryUsed(),
                cb.getUsed() - before
            );
        } finally {
            context.releaseQueryConstructionMemory();
        }
        assertEquals(before, cb.getUsed());
    }

    public void testDeserializedTermsChargedAgainAfterRelease() throws IOException {
        TermsQueryBuilder deserialized = copyQuery(new TermsQueryBuilder(KEYWORD_FIELD_NAME, randomTermsList(5_000)));
        long decodedBytes = deserialized.getValues().decodedBytesOverWire();

        CircuitBreaker cb = createCircuitBreakerService();
        long before = cb.getUsed();
        for (int round = 0; round < 2; round++) {
            SearchExecutionContext context = new SearchExecutionContext(createSearchExecutionContext(), cb);
            try {
                deserialized.toQuery(context);
                // building again on the same context still holds the shared copy once
                deserialized.toQuery(context);
                assertEquals(decodedBytes + context.getQueryConstructionMemoryUsed(), cb.getUsed() - before);
            } finally {
                context.releaseQueryConstructionMemory();
            }
            assertEquals(before, cb.getUsed());
        }
    }

    public void testDeserializedTermsReleasedWhenQueryBuildFails() throws IOException {
        // the values are charged before the date field fails to parse them
        TermsQueryBuilder deserialized = copyQuery(new TermsQueryBuilder(DATE_FIELD_NAME, randomTermsList(100)));
        long decodedBytes = deserialized.getValues().decodedBytesOverWire();

        CircuitBreaker cb = createCircuitBreakerService();
        SearchExecutionContext context = new SearchExecutionContext(createSearchExecutionContext(), cb);
        long before = cb.getUsed();
        try {
            expectThrows(ElasticsearchParseException.class, () -> deserialized.toQuery(context));
            assertEquals(decodedBytes + context.getQueryConstructionMemoryUsed(), cb.getUsed() - before);
        } finally {
            context.releaseQueryConstructionMemory();
        }
        assertEquals(before, cb.getUsed());
    }

    public void testDecodedBytesOverWireMatchesHeap() throws IOException {
        // roughly the 60k ids measured in #162788, plus numeric terms that take the non-BytesRef estimate
        List<TermsQueryBuilder> builders = List.of(
            new TermsQueryBuilder(KEYWORD_FIELD_NAME, randomTermsList(60_000)),
            new TermsQueryBuilder(INT_FIELD_NAME, randomList(60_000, 60_000, ESTestCase::randomInt))
        );
        for (TermsQueryBuilder original : builders) {
            long serializedBytes;
            try (BytesStreamOutput out = new BytesStreamOutput()) {
                original.getValues().writeTo(out);
                serializedBytes = out.size();
            }
            TermsQueryBuilder deserialized = copyQuery(original);
            // RamUsageTester cannot look inside JDK lists and leaves out their reference array
            long listReferences = (long) RamUsageEstimator.NUM_BYTES_OBJECT_REF * deserialized.getValues().size();
            long heapOverWire = RamUsageTester.ramUsed(deserialized.getValues()) + listReferences - serializedBytes;
            assertEquals(original.fieldName(), heapOverWire, deserialized.getValues().decodedBytesOverWire(), heapOverWire * 0.05);
        }
    }

    /**
     * A {@code terms} list parsed from a request is held by the coordinator for as long as the search, while the request body it came
     * from is charged to the in-flight requests breaker. The parsed form must therefore stay close to the size of that body, or the
     * breaker undercounts what the coordinator retains (#162788).
     */
    public void testParsedTermsStayCloseToRequestBodySize() throws IOException {
        List<String> terms = randomTermsList(60_000);
        String json = "{\"terms\": {\"" + KEYWORD_FIELD_NAME + "\": [\"" + String.join("\",\"", terms) + "\"]}}";
        TermsQueryBuilder parsed = (TermsQueryBuilder) parseQuery(json);
        // RamUsageTester cannot look inside JDK lists and leaves out their reference array
        long retained = RamUsageTester.ramUsed(parsed.getValues()) + (long) RamUsageEstimator.NUM_BYTES_OBJECT_REF * terms.size();
        long bodyBytes = json.getBytes(StandardCharsets.UTF_8).length;
        assertThat("parsed [" + retained + "] bytes from a [" + bodyBytes + "] byte body", retained, lessThan(3 * bodyBytes));
    }

    /**
     * A parsed list mixes ASCII terms, which are narrowed straight from the chars, with terms of every other width, which go through the
     * list's shared buffer. Each must come out as the same UTF-8 as {@code new BytesRef(String)}, in an array of exactly its size.
     */
    public void testParsedTermsAreExactSizedUtf8() throws IOException {
        List<String> terms = new ArrayList<>();
        for (int i = 0; i < 500; i++) {
            terms.add(switch (i % 5) {
                case 0 -> randomAlphaOfLengthBetween(1, 100);
                case 1 -> randomRealisticUnicodeOfLengthBetween(1, 100);
                case 2 -> new String(Character.toChars(0x1F600 + randomIntBetween(0, 0x3F))).repeat(randomIntBetween(1, 30));
                case 3 -> String.valueOf((char) randomIntBetween(0x4E00, 0x9FFF)).repeat(randomIntBetween(1, 30));
                case 4 -> randomAlphaOfLengthBetween(1, 10) + randomFrom("\u00E9", "\u65E5", "\uD83D\uDE00");
                default -> throw new AssertionError();
            });
        }
        XContentBuilder json = XContentFactory.jsonBuilder().startObject().startObject("terms");
        json.array(KEYWORD_FIELD_NAME, terms.toArray(String[]::new));
        json.endObject().endObject();

        TermsQueryBuilder parsed = (TermsQueryBuilder) parseQuery(Strings.toString(json));

        Iterator<?> actual = parsed.getValues().iterator();
        for (String term : terms) {
            BytesRef expected = new BytesRef(term);
            BytesRef bytes = (BytesRef) actual.next();
            assertEquals(term, expected, bytes);
            assertEquals(term, 0, bytes.offset);
            assertEquals(term, bytes.length, bytes.bytes.length);
        }
        assertFalse(actual.hasNext());
    }

    /** The limit is on bytes, so a term that fits in chars can still be too long once it is encoded. */
    public void testParsedTermLongerThanIndexableLengthInBytesIsRejected() throws IOException {
        String asciiAtLimit = "a".repeat(IndexWriter.MAX_TERM_LENGTH);
        assertThat(parseSingleTerm(asciiAtLimit).length, equalTo(IndexWriter.MAX_TERM_LENGTH));

        // 3 bytes per char: 10,922 chars fit in 32,766 bytes and 10,923 do not
        String cjkAtLimit = "中".repeat(IndexWriter.MAX_TERM_LENGTH / 3);
        assertThat(parseSingleTerm(cjkAtLimit).length, equalTo(IndexWriter.MAX_TERM_LENGTH));
        expectThrows(IllegalArgumentException.class, () -> parseSingleTerm(cjkAtLimit + "中"));

        expectThrows(IllegalArgumentException.class, () -> parseSingleTerm(asciiAtLimit + "a"));
    }

    private BytesRef parseSingleTerm(String term) throws IOException {
        TermsQueryBuilder parsed = (TermsQueryBuilder) parseQuery("{\"terms\": {\"" + KEYWORD_FIELD_NAME + "\": [\"" + term + "\"]}}");
        return (BytesRef) parsed.getValues().iterator().next();
    }

    private static List<String> randomTermsList(int count) {
        List<String> terms = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            terms.add(randomAlphaOfLength(20) + i);
        }
        return terms;
    }

    @Override
    protected QueryBuilder parseQuery(XContentParser parser) throws IOException {
        QueryBuilder query = super.parseQuery(parser);
        assertThat(query, CoreMatchers.instanceOf(TermsQueryBuilder.class));
        return query;
    }
}
