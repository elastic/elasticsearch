/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.wildcard.mapper;

import org.apache.lucene.document.BinaryDocValuesField;
import org.apache.lucene.document.Document;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.FuzzyQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.RegExp;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.MultiValuedBinaryDocValuesField;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.test.ESTestCase;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.when;

public class WildcardAutomatonCacheTests extends ESTestCase {

    private static final CircuitBreaker BREAKER = NoopCircuitBreaker.INSTANCE;

    private static final String[] NON_ASCII = { "héllo", "HÉLLO", "bücher.de", "пример.рф", "例え.テスト", "a😀b", "ǅemal", "straße" };

    /**
     * Runs random wildcard, regexp and fuzzy queries over random ASCII and non-ASCII values with the cache off, then twice with
     * it on (a miss, then a hit) in a shuffled order that mixes keys differing only in one flag. The documents each query
     * matches must be the same ones, and in the second round every query must be served from the cache.
     */
    public void testCachedAutomataMatchFreshOnes() throws IOException {
        List<String> values = new ArrayList<>(List.of(NON_ASCII));
        for (int i = 0; i < 100; i++) {
            values.add(switch (between(0, 2)) {
                case 0 -> randomAlphaOfLengthBetween(1, 12);
                case 1 -> randomUnicodeOfLengthBetween(1, 12);
                default -> randomAlphaOfLength(3).toLowerCase(Locale.ROOT) + "." + randomFrom(NON_ASCII);
            });
        }
        List<Function<WildcardAutomatonCache, Query>> queries = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            String value = randomFrom(values);
            String wildcard = randomWildcard(value);
            String regexp = randomRegexp(value);
            int flags = randomFrom(0, RegExp.ASCII_CASE_INSENSITIVE, RegExp.CASE_INSENSITIVE);
            int maxEdits = between(0, 2);
            int prefixLength = between(0, 2);
            boolean transpositions = randomBoolean();
            for (boolean caseInsensitive : new boolean[] { false, true }) {
                queries.add(
                    cache -> BinaryDvConfirmedQuery.fromWildcardQuery(
                        Queries.ALL_DOCS_INSTANCE,
                        "f",
                        wildcard,
                        caseInsensitive,
                        false,
                        BREAKER,
                        cache
                    )
                );
            }
            queries.add(
                cache -> BinaryDvConfirmedQuery.fromRegexpQuery(
                    Queries.ALL_DOCS_INSTANCE,
                    "f",
                    regexp,
                    RegExp.ALL,
                    flags,
                    10000,
                    false,
                    BREAKER,
                    cache
                )
            );
            queries.add(
                cache -> BinaryDvConfirmedQuery.fromRegexpQuery(
                    Queries.ALL_DOCS_INSTANCE,
                    "f",
                    regexp,
                    RegExp.ALL,
                    0,
                    10000,
                    false,
                    BREAKER,
                    cache
                )
            );
            queries.add(cache -> {
                FuzzyQuery fuzzy = new FuzzyQuery(new Term("f", value), maxEdits, prefixLength, 50, transpositions);
                return BinaryDvConfirmedQuery.fromFuzzyQuery(Queries.ALL_DOCS_INSTANCE, "f", value, fuzzy, false, BREAKER, cache);
            });
        }

        try (Directory dir = newDirectory(); RandomIndexWriter writer = new RandomIndexWriter(random(), dir)) {
            for (String value : values) {
                Document document = new Document();
                BytesRef encoded = MultiValuedBinaryDocValuesField.IntegratedCount.encode(List.of(new BytesRef(value)));
                document.add(new BinaryDocValuesField("f", encoded));
                writer.addDocument(document);
            }
            try (DirectoryReader reader = writer.getReader()) {
                IndexSearcher searcher = new IndexSearcher(reader);
                List<Set<Integer>> expected = new ArrayList<>();
                for (var query : queries) {
                    expected.add(matchingDocs(searcher, query.apply(WildcardAutomatonCache.NOOP)));
                }

                WildcardAutomatonCache cache = new WildcardAutomatonCache(64 << 20, 2 << 20);
                for (int round = 0; round < 2; round++) {
                    List<Integer> order = IntStream.range(0, queries.size()).boxed().collect(Collectors.toCollection(ArrayList::new));
                    Collections.shuffle(order, random());
                    for (int i : order) {
                        long hitsBefore = cache.hits();
                        Query query = queries.get(i).apply(cache);
                        if (round == 1) {
                            assertThat("query [" + query + "] was not served from the cache", cache.hits(), equalTo(hitsBefore + 1));
                        }
                        assertThat(query.toString(), matchingDocs(searcher, query), equalTo(expected.get(i)));
                    }
                }
                assertThat(cache.size(), greaterThan(0));
                assertThat(cache.tooLargeRejections(), equalTo(0L));
                assertThat(cache.evictions(), equalTo(0L));
            }
        }
    }

    private static Set<Integer> matchingDocs(IndexSearcher searcher, Query query) throws IOException {
        Set<Integer> docs = new HashSet<>();
        for (ScoreDoc scoreDoc : searcher.search(query, searcher.getIndexReader().maxDoc() + 1).scoreDocs) {
            docs.add(scoreDoc.doc);
        }
        return docs;
    }

    public void testRegexpMatchesAllIsCached() {
        WildcardAutomatonCache cache = new WildcardAutomatonCache(1 << 20, 1 << 20);
        MappedFieldType fieldType = new WildcardFieldMapper.Builder("field", IndexVersion.current(), () -> cache).build(
            MapperBuilderContext.root(false, false)
        ).fieldType();
        for (int round = 0; round < 2; round++) {
            long hitsBefore = cache.hits();
            Query all = fieldType.regexpQuery(".*", RegExp.ALL, 0, 10000, null, WildcardFieldMapperTests.MOCK_CONTEXT);
            assertThat(all, instanceOf(FieldExistsQuery.class));
            Query some = fieldType.regexpQuery("ab.*", RegExp.ALL, 0, 10000, null, WildcardFieldMapperTests.MOCK_CONTEXT);
            assertThat(some, not(instanceOf(FieldExistsQuery.class)));
            // the second round finds the two "matches all" checks and the run automaton of "ab.*" in the cache
            assertThat(cache.hits() - hitsBefore, equalTo(round == 0 ? 0L : 3L));
        }
        assertThat(cache.size(), equalTo(3));
    }

    /**
     * Automata built without a circuit breaker (index-time contexts such as percolator registration) skip the construction limits
     * that apply under a breaker, so they neither use the cache nor fill it.
     */
    public void testBuildsWithoutBreakerBypassTheCache() {
        List<BiFunction<WildcardAutomatonCache, CircuitBreaker, Query>> builds = List.of(
            (cache, breaker) -> BinaryDvConfirmedQuery.fromWildcardQuery(
                Queries.ALL_DOCS_INSTANCE,
                "f",
                "*ab*",
                false,
                false,
                breaker,
                cache
            ),
            (cache, breaker) -> BinaryDvConfirmedQuery.fromRegexpQuery(
                Queries.ALL_DOCS_INSTANCE,
                "f",
                "ab.*",
                RegExp.ALL,
                0,
                10000,
                false,
                breaker,
                cache
            ),
            (cache, breaker) -> {
                FuzzyQuery fuzzy = new FuzzyQuery(new Term("f", "abc"), 1, 0, 50, true);
                return BinaryDvConfirmedQuery.fromFuzzyQuery(Queries.ALL_DOCS_INSTANCE, "f", "abc", fuzzy, false, breaker, cache);
            }
        );
        for (var build : builds) {
            WildcardAutomatonCache cache = new WildcardAutomatonCache(1 << 20, 1 << 20);
            build.apply(cache, null);
            build.apply(cache, null);
            assertThat(cache.size(), equalTo(0));
            assertThat(cache.hits(), equalTo(0L));

            build.apply(cache, BREAKER);
            assertThat(cache.size(), equalTo(1));
            build.apply(cache, BREAKER);
            assertThat(cache.hits(), equalTo(1L));

            build.apply(cache, null);
            assertThat("a build without a breaker doesn't use the entry", cache.hits(), equalTo(1L));
        }
    }

    /** The "matches all" check follows the same rule as the automata. */
    public void testRegexpMatchesAllWithoutBreakerBypassesTheCache() {
        WildcardAutomatonCache cache = new WildcardAutomatonCache(1 << 20, 1 << 20);
        MappedFieldType fieldType = new WildcardFieldMapper.Builder("field", IndexVersion.current(), () -> cache).build(
            MapperBuilderContext.root(false, false)
        ).fieldType();
        SearchExecutionContext unguarded = WildcardFieldMapperTests.createMockSearchExecutionContext(true, IndexVersion.current());
        when(unguarded.getCircuitBreaker()).thenReturn(null);

        fieldType.regexpQuery("ab.*", RegExp.ALL, 0, 10000, null, unguarded);
        fieldType.regexpQuery("ab.*", RegExp.ALL, 0, 10000, null, unguarded);
        assertThat(cache.size(), equalTo(0));
        assertThat(cache.hits(), equalTo(0L));

        fieldType.regexpQuery("ab.*", RegExp.ALL, 0, 10000, null, WildcardFieldMapperTests.MOCK_CONTEXT);
        assertThat("the check and the run automaton are cached", cache.size(), equalTo(2));
    }

    /** Field types with different caches (nodes in one JVM) never see each other's entries. */
    public void testFieldTypesOfDifferentCachesAreIndependent() {
        WildcardAutomatonCache first = new WildcardAutomatonCache(1 << 20, 1 << 20);
        WildcardAutomatonCache second = new WildcardAutomatonCache(1 << 20, 1 << 20);
        for (WildcardAutomatonCache cache : new WildcardAutomatonCache[] { first, second, WildcardAutomatonCache.NOOP }) {
            MappedFieldType fieldType = new WildcardFieldMapper.Builder("field", IndexVersion.current(), () -> cache).build(
                MapperBuilderContext.root(false, false)
            ).fieldType();
            fieldType.regexpQuery("ab.*", RegExp.ALL, 0, 10000, null, WildcardFieldMapperTests.MOCK_CONTEXT);
        }
        assertThat(first.size(), equalTo(2));
        assertThat(second.size(), equalTo(2));
        assertThat(first.hits() + second.hits(), equalTo(0L));
    }

    public void testFailedBuildsAreNotCached() throws IOException {
        WildcardAutomatonCache cache = new WildcardAutomatonCache(1 << 20, 1 << 20);
        for (int round = 0; round < 2; round++) {
            expectThrows(
                IllegalArgumentException.class,
                () -> BinaryDvConfirmedQuery.fromWildcardQuery(
                    Queries.ALL_DOCS_INSTANCE,
                    "f",
                    "*a????????????*",
                    false,
                    false,
                    BREAKER,
                    cache
                )
            );
        }
        assertThat(cache.size(), equalTo(0));
    }

    private static Accountable bytes(long size) {
        return () -> size;
    }

    private static void put(WildcardAutomatonCache cache, String key, long size) {
        cache.computeIfAbsent(key, () -> bytes(size));
    }

    /** Whether the key is served from the cache. A miss builds and caches the key, so check keys that must be gone last. */
    private static boolean isCached(WildcardAutomatonCache cache, String key) {
        long hits = cache.hits();
        put(cache, key, 0);
        return cache.hits() == hits + 1;
    }

    public void testNoopCacheAlwaysBuilds() {
        AtomicInteger builds = new AtomicInteger();
        for (int i = 0; i < 3; i++) {
            assertThat(WildcardAutomatonCache.NOOP.computeIfAbsent("k", builds::incrementAndGet), equalTo(i + 1));
        }
        assertThat(WildcardAutomatonCache.NOOP.size(), equalTo(0));
    }

    public void testCacheIsOffUnlessMaxBytesIsSet() {
        assertSame(WildcardAutomatonCache.NOOP, WildcardAutomatonCache.create(Settings.EMPTY));
        assertNotSame(
            WildcardAutomatonCache.NOOP,
            WildcardAutomatonCache.create(Settings.builder().put("wildcard.automaton_cache.max_bytes", "1mb").build())
        );
    }

    public void testBuilderIsCalledOnceForAKeyThatIsCached() {
        WildcardAutomatonCache cache = new WildcardAutomatonCache(1 << 20, 1 << 20);
        AtomicInteger builds = new AtomicInteger();
        for (int i = 0; i < 3; i++) {
            assertThat(cache.computeIfAbsent("k", builds::incrementAndGet), equalTo(1));
        }
        assertThat(cache.hits(), equalTo(2L));
    }

    public void testEntryLargerThanTheEntryCapIsRejectedWhileThereIsRoom() {
        long maxEntryBytes = between(1_000, 10_000);
        WildcardAutomatonCache cache = new WildcardAutomatonCache(1 << 30, maxEntryBytes);
        put(cache, "too large", maxEntryBytes + 1);
        assertThat(cache.size(), equalTo(0));
        assertThat(cache.tooLargeRejections(), equalTo(1L));
        assertThat(cache.evictions(), equalTo(0L));
        assertThat(cache.bytes(), equalTo(0L));

        put(cache, "fits", 100);
        assertThat(cache.size(), equalTo(1));
        assertThat(cache.tooLargeRejections(), equalTo(1L));
    }

    public void testLeastRecentlyUsedEntriesAreEvicted() {
        // an entry weighs ENTRY_OVERHEAD_BYTES + 2 * key length + its size: 1,200 bytes here, so 8 entries fit in 10,000
        long valueBytes = 1_200 - WildcardAutomatonCache.ENTRY_OVERHEAD_BYTES - 4;
        WildcardAutomatonCache cache = new WildcardAutomatonCache(10_000, 10_000);
        for (int i = 0; i < 8; i++) {
            put(cache, "k" + i, valueBytes);
        }
        assertThat(cache.size(), equalTo(8));
        assertThat(cache.evictions(), equalTo(0L));

        assertTrue(isCached(cache, "k0")); // k0 is now the most recently used, k1 the least
        put(cache, "k8", valueBytes);

        assertThat(cache.evictions(), equalTo(1L));
        assertThat(cache.bytes(), lessThanOrEqualTo(10_000L));
        assertTrue(isCached(cache, "k0"));
        assertTrue(isCached(cache, "k8"));
        assertFalse("the least recently used entry is evicted", isCached(cache, "k1"));
    }

    public void testEntriesExpireAfterTheyWereLastUsed() {
        WildcardAutomatonCache cache = new WildcardAutomatonCache(1 << 20, 1 << 20, TimeValue.timeValueMillis(20));
        put(cache, "k", 100);
        safeSleep(200);
        // the expired entry is removed by the next insert; whether the new entry is still there later depends on the timing
        put(cache, "other", 100);
        assertThat(cache.size(), equalTo(1));
        assertThat(cache.evictions(), equalTo(1L));
        assertFalse("an entry that was not used within the timeout is not served", isCached(cache, "k"));
    }

    public void testNodeSettingsConfigureTheCache() {
        Settings.Builder settings = Settings.builder().put("wildcard.automaton_cache.max_bytes", "3mb");
        WildcardAutomatonCache defaults = WildcardAutomatonCache.create(settings.build());
        assertThat(defaults.maxBytes(), equalTo(3L << 20));
        assertThat(defaults.maxEntryBytes(), equalTo(2L << 20));
        assertThat("entries do not expire by default", defaults.expireAfterAccessNanos(), lessThanOrEqualTo(0L));

        settings.put("wildcard.automaton_cache.max_entry_bytes", "1mb").put("wildcard.automaton_cache.expire_after_access", "1d");
        WildcardAutomatonCache configured = WildcardAutomatonCache.create(settings.build());
        assertThat(configured.maxEntryBytes(), equalTo(1L << 20));
        assertThat(configured.expireAfterAccessNanos(), equalTo(TimeValue.timeValueDays(1).nanos()));
    }

    public void testMaxEntryBytesMustBePositive() {
        Settings settings = Settings.builder().put("wildcard.automaton_cache.max_entry_bytes", "0b").build();
        expectThrows(IllegalArgumentException.class, () -> WildcardAutomatonCache.MAX_ENTRY_BYTES.get(settings));
    }

    public void testEntryLargerThanTheWholeCacheIsRejected() {
        WildcardAutomatonCache cache = new WildcardAutomatonCache(1_000, 1 << 20);
        put(cache, "k", 2_000);
        assertThat(cache.size(), equalTo(0));
        assertThat(cache.tooLargeRejections(), equalTo(1L));
    }

    /**
     * Queries that differ in exactly one input of an automaton must not share an entry, so the cache holds one entry per
     * distinct query and serves each of them again. A key that left an input out would merge two of them.
     */
    public void testQueriesThatDifferInOneInputHaveTheirOwnEntries() {
        List<Function<WildcardAutomatonCache, Query>> queries = new ArrayList<>();
        for (boolean caseInsensitive : new boolean[] { false, true }) {
            queries.add(
                cache -> BinaryDvConfirmedQuery.fromWildcardQuery(
                    Queries.ALL_DOCS_INSTANCE,
                    "f",
                    "*ab*",
                    caseInsensitive,
                    false,
                    BREAKER,
                    cache
                )
            );
        }
        queries.add(
            cache -> BinaryDvConfirmedQuery.fromWildcardQuery(Queries.ALL_DOCS_INSTANCE, "f", "*ac*", false, false, BREAKER, cache)
        );
        // the base regexp, and one variation of each of its inputs
        for (Object[] regexp : new Object[][] {
            { "ab.*", RegExp.ALL, 0, 10_000 },
            { "ac.*", RegExp.ALL, 0, 10_000 },
            { "ab.*", RegExp.NONE, 0, 10_000 },
            { "ab.*", RegExp.ALL, RegExp.CASE_INSENSITIVE, 10_000 },
            { "ab.*", RegExp.ALL, 0, 20_000 } }) {
            queries.add(
                cache -> BinaryDvConfirmedQuery.fromRegexpQuery(
                    Queries.ALL_DOCS_INSTANCE,
                    "f",
                    (String) regexp[0],
                    (int) regexp[1],
                    (int) regexp[2],
                    (int) regexp[3],
                    false,
                    BREAKER,
                    cache
                )
            );
        }
        // the base fuzzy query, and one variation of each of its inputs
        for (Object[] fuzzy : new Object[][] {
            { "abc", 1, 0, true },
            { "abd", 1, 0, true },
            { "abc", 2, 0, true },
            { "abc", 1, 1, true },
            { "abc", 1, 0, false } }) {
            queries.add(cache -> {
                String term = (String) fuzzy[0];
                FuzzyQuery query = new FuzzyQuery(new Term("f", term), (int) fuzzy[1], (int) fuzzy[2], 50, (boolean) fuzzy[3]);
                return BinaryDvConfirmedQuery.fromFuzzyQuery(Queries.ALL_DOCS_INSTANCE, "f", term, query, false, BREAKER, cache);
            });
        }

        WildcardAutomatonCache cache = new WildcardAutomatonCache(1 << 20, 1 << 20);
        for (var query : queries) {
            query.apply(cache);
        }
        assertThat(cache.size(), equalTo(queries.size()));
        assertThat(cache.hits(), equalTo(0L));
        for (var query : queries) {
            query.apply(cache);
        }
        assertThat(cache.size(), equalTo(queries.size()));
        assertThat(cache.hits(), equalTo((long) queries.size()));
    }

    /** Same for the check whether a regexp matches everything, which the field type makes before it builds the query. */
    public void testRegexpsThatDifferInOneInputHaveTheirOwnMatchesAllEntries() {
        WildcardAutomatonCache cache = new WildcardAutomatonCache(1 << 20, 1 << 20);
        MappedFieldType fieldType = new WildcardFieldMapper.Builder("field", IndexVersion.current(), () -> cache).build(
            MapperBuilderContext.root(false, false)
        ).fieldType();
        int[][] variations = {
            { RegExp.ALL, 0, 10_000 },
            { RegExp.NONE, 0, 10_000 },
            { RegExp.ALL, RegExp.CASE_INSENSITIVE, 10_000 },
            { RegExp.ALL, 0, 20_000 } };
        for (int[] v : variations) {
            fieldType.regexpQuery("ab.*", v[0], v[1], v[2], null, WildcardFieldMapperTests.MOCK_CONTEXT);
        }
        // each variation caches the answer to the check and the automaton of the query
        assertThat(cache.size(), equalTo(2 * variations.length));
        assertThat(cache.hits(), equalTo(0L));
    }

    public void testBytesStayWithinTheBudgetWhileEvicting() {
        long maxBytes = between(10_000, 50_000);
        WildcardAutomatonCache cache = new WildcardAutomatonCache(maxBytes, between(500, 5_000));
        for (int i = 0; i < 1000; i++) {
            put(cache, "key" + i, between(0, 6_000));
            assertThat(cache.bytes(), lessThanOrEqualTo(maxBytes));
        }
        assertThat(cache.evictions(), greaterThan(0L));
    }

    /** Replaces random code points of {@code value} with wildcard syntax. */
    private static String randomWildcard(String value) {
        StringBuilder sb = new StringBuilder();
        value.codePoints().forEach(c -> {
            switch (between(0, 5)) {
                case 0 -> sb.append('*');
                case 1 -> sb.append('?');
                default -> {
                    if (c == '*' || c == '?' || c == '\\') {
                        sb.append('\\');
                    }
                    sb.appendCodePoint(c);
                }
            }
        });
        return randomBoolean() ? "*" + sb : sb.toString();
    }

    /** Builds a regexp around a random, escaped substring of {@code value}. */
    private static String randomRegexp(String value) {
        int[] codePoints = value.codePoints().toArray();
        int from = between(0, codePoints.length - 1);
        int to = between(from + 1, codePoints.length);
        StringBuilder literal = new StringBuilder();
        for (int i = from; i < to; i++) {
            if (Character.isLetterOrDigit(codePoints[i]) == false) {
                literal.append('\\');
            }
            literal.appendCodePoint(codePoints[i]);
        }
        return switch (between(0, 3)) {
            case 0 -> ".*" + literal + ".*";
            case 1 -> literal + ".*";
            case 2 -> "(" + literal + "|[a-z]+)\\..*";
            default -> ".*" + literal + "[^.]{0,3}";
        };
    }

}
