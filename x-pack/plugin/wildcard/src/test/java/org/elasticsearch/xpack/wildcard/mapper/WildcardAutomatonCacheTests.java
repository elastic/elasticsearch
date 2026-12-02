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
import org.apache.lucene.search.WildcardQuery;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.apache.lucene.util.automaton.Operations;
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
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.function.Function;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.when;

public class WildcardAutomatonCacheTests extends ESTestCase {

    private static final CircuitBreaker BREAKER = NoopCircuitBreaker.INSTANCE;

    private static final String[] NON_ASCII = { "héllo", "HÉLLO", "bücher.de", "пример.рф", "例え.テスト", "a😀b", "ǅemal", "straße" };

    private record TestQuery(Function<WildcardAutomatonCache, Query> build) {}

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
        List<TestQuery> queries = new ArrayList<>();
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
                    new TestQuery(
                        cache -> BinaryDvConfirmedQuery.fromWildcardQuery(
                            Queries.ALL_DOCS_INSTANCE,
                            "f",
                            wildcard,
                            caseInsensitive,
                            false,
                            BREAKER,
                            cache
                        )
                    )
                );
            }
            queries.add(
                new TestQuery(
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
                )
            );
            queries.add(
                new TestQuery(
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
                )
            );
            queries.add(new TestQuery(cache -> {
                FuzzyQuery fuzzy = new FuzzyQuery(new Term("f", value), maxEdits, prefixLength, 50, transpositions);
                return BinaryDvConfirmedQuery.fromFuzzyQuery(Queries.ALL_DOCS_INSTANCE, "f", value, fuzzy, false, BREAKER, cache);
            }));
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
                for (TestQuery query : queries) {
                    expected.add(matchingDocs(searcher, query.build.apply(null)));
                }

                WildcardAutomatonCache cache = new WildcardAutomatonCache(64 << 20, 2 << 20);
                for (int round = 0; round < 2; round++) {
                    List<Integer> order = new ArrayList<>();
                    for (int i = 0; i < queries.size(); i++) {
                        order.add(i);
                    }
                    Collections.shuffle(order, random());
                    for (int i : order) {
                        long hitsBefore = cache.hits();
                        Query query = queries.get(i).build.apply(cache);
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
        List<Function<WildcardAutomatonCache, Function<CircuitBreaker, Query>>> builds = List.of(
            cache -> breaker -> BinaryDvConfirmedQuery.fromWildcardQuery(
                Queries.ALL_DOCS_INSTANCE,
                "f",
                "*ab*",
                false,
                false,
                breaker,
                cache
            ),
            cache -> breaker -> BinaryDvConfirmedQuery.fromRegexpQuery(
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
            cache -> breaker -> {
                FuzzyQuery fuzzy = new FuzzyQuery(new Term("f", "abc"), 1, 0, 50, true);
                return BinaryDvConfirmedQuery.fromFuzzyQuery(Queries.ALL_DOCS_INSTANCE, "f", "abc", fuzzy, false, breaker, cache);
            }
        );
        for (var build : builds) {
            WildcardAutomatonCache cache = new WildcardAutomatonCache(1 << 20, 1 << 20);
            build.apply(cache).apply(null);
            build.apply(cache).apply(null);
            assertThat(cache.size(), equalTo(0));
            assertThat(cache.hits(), equalTo(0L));

            build.apply(cache).apply(BREAKER);
            assertThat(cache.size(), equalTo(1));
            build.apply(cache).apply(BREAKER);
            assertThat(cache.hits(), equalTo(1L));

            build.apply(cache).apply(null);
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
        for (WildcardAutomatonCache cache : new WildcardAutomatonCache[] { first, second, null }) {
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

    public void testEntryLargerThanTheEntryCapIsRejectedWhileThereIsRoom() {
        long maxEntryBytes = between(1_000, 10_000);
        WildcardAutomatonCache cache = new WildcardAutomatonCache(1 << 30, maxEntryBytes);
        cache.insert("too large", (Accountable) () -> maxEntryBytes + 1);
        assertNull(cache.lookup("too large"));
        assertThat(cache.tooLargeRejections(), equalTo(1L));
        assertThat(cache.evictions(), equalTo(0L));
        assertThat(cache.bytes(), equalTo(0L));

        cache.insert("fits", (Accountable) () -> 100);
        assertNotNull(cache.lookup("fits"));
        assertThat(cache.tooLargeRejections(), equalTo(1L));
    }

    public void testLeastRecentlyUsedEntriesAreEvicted() {
        // an entry weighs 128 + 2 * key length + its size: 1,130 bytes here, so 8 entries fit in 10,000
        WildcardAutomatonCache cache = new WildcardAutomatonCache(10_000, 10_000);
        for (int i = 0; i < 8; i++) {
            cache.insert("k" + i, (Accountable) () -> 1_000 - 2);
        }
        assertThat(cache.size(), equalTo(8));
        assertThat(cache.evictions(), equalTo(0L));

        assertNotNull(cache.lookup("k0")); // k0 is now the most recently used, k1 the least
        cache.insert("k8", (Accountable) () -> 1_000 - 2);

        assertNull("the least recently used entry is evicted", cache.lookup("k1"));
        assertNotNull(cache.lookup("k0"));
        assertNotNull(cache.lookup("k8"));
        assertThat(cache.evictions(), equalTo(1L));
        assertThat(cache.bytes(), lessThanOrEqualTo(10_000L));
    }

    public void testEntriesExpireAfterTheyWereLastUsed() {
        WildcardAutomatonCache cache = new WildcardAutomatonCache(1 << 20, 1 << 20, TimeValue.timeValueMillis(20));
        cache.insert("k", (Accountable) () -> 100);
        safeSleep(200);
        assertNull("an entry that was not used within the timeout is not served", cache.lookup("k"));
        // the expired entry is removed by the next insert
        cache.insert("other", (Accountable) () -> 100);
        assertThat(cache.size(), equalTo(1));
        assertThat(cache.evictions(), equalTo(1L));
        assertNotNull(cache.lookup("other"));
    }

    public void testEntriesDoNotExpireByDefault() {
        WildcardAutomatonCache cache = new WildcardAutomatonCache(1 << 20, 1 << 20);
        cache.insert("k", (Accountable) () -> 100);
        safeSleep(50);
        assertNotNull(cache.lookup("k"));
    }

    public void testExpiryIsConfiguredByTheNodeSettings() {
        Settings.Builder settings = Settings.builder().put("wildcard.automaton_cache.max_bytes", "1mb");
        assertNotNull(WildcardAutomatonCache.create(settings.build()));
        settings.put("wildcard.automaton_cache.expire_after_access", "1d");
        assertThat(WildcardAutomatonCache.EXPIRE_AFTER_ACCESS.get(settings.build()), equalTo(TimeValue.timeValueDays(1)));
        assertNotNull(WildcardAutomatonCache.create(settings.build()));
    }

    public void testBytesStayWithinTheBudgetWhileEvicting() {
        long maxBytes = between(10_000, 50_000);
        WildcardAutomatonCache cache = new WildcardAutomatonCache(maxBytes, between(500, 5_000));
        for (int i = 0; i < 1000; i++) {
            long size = between(0, 6_000);
            cache.insert("key" + i, (Accountable) () -> size);
            assertThat(cache.bytes(), lessThanOrEqualTo(maxBytes));
        }
        assertThat(cache.evictions(), greaterThan(0L));
    }

    /**
     * Threads share a cache that is small enough to fill up while they run, and check every automaton they get, cached or
     * not, against one built fresh for the same pattern.
     */
    public void testConcurrentAccess() throws Exception {
        List<String> patterns = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            patterns.add(randomWildcard(randomBoolean() ? randomAlphaOfLengthBetween(2, 10) : randomFrom(NON_ASCII)));
        }
        List<ByteRunAutomaton> fresh = new ArrayList<>();
        for (String pattern : patterns) {
            fresh.add(freshWildcard(pattern));
        }
        WildcardAutomatonCache cache = new WildcardAutomatonCache(between(20_000, 200_000), 1 << 20);
        int threadCount = between(2, 8);
        CyclicBarrier barrier = new CyclicBarrier(threadCount);
        List<Thread> threads = new ArrayList<>();
        List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());
        for (int t = 0; t < threadCount; t++) {
            long seed = randomLong();
            threads.add(new Thread(() -> {
                try {
                    Random random = new Random(seed);
                    barrier.await();
                    for (int i = 0; i < 2000; i++) {
                        int p = random.nextInt(patterns.size());
                        String key = patterns.get(p);
                        ByteRunAutomaton automaton = cache.lookup(key);
                        if (automaton == null) {
                            automaton = freshWildcard(key);
                            cache.insert(key, automaton);
                        }
                        byte[] input = (random.nextBoolean() ? key.replace('*', 'x').replace('?', 'y') : randomInput(random)).getBytes(
                            StandardCharsets.UTF_8
                        );
                        if (automaton.run(input, 0, input.length) != fresh.get(p).run(input, 0, input.length)) {
                            throw new AssertionError("cached automaton for [" + key + "] disagrees with a fresh one");
                        }
                    }
                } catch (Throwable e) {
                    failures.add(e);
                }
            }));
        }
        threads.forEach(Thread::start);
        for (Thread thread : threads) {
            thread.join();
        }
        assertThat(failures, equalTo(List.of()));
        assertThat(cache.bytes(), lessThanOrEqualTo(cache.maxBytes()));
    }

    private static ByteRunAutomaton freshWildcard(String pattern) {
        return new ByteRunAutomaton(WildcardQuery.toAutomaton(new Term("f", pattern), Operations.DEFAULT_DETERMINIZE_WORK_LIMIT));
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

    private static String randomInput(Random random) {
        String alphabet = "abcxyzABC.é日😀";
        int[] codePoints = alphabet.codePoints().toArray();
        StringBuilder sb = new StringBuilder();
        for (int i = random.nextInt(12); i > 0; i--) {
            sb.appendCodePoint(codePoints[random.nextInt(codePoints.length)]);
        }
        return sb.toString();
    }
}
