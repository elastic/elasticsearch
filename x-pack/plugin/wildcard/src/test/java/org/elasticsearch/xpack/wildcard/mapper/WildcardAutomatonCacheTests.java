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
import org.apache.lucene.search.WildcardQuery;
import org.apache.lucene.store.Directory;
import org.apache.lucene.tests.index.RandomIndexWriter;
import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.apache.lucene.util.automaton.Operations;
import org.apache.lucene.util.automaton.RegExp;
import org.elasticsearch.common.lucene.search.Queries;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.MapperBuilderContext;
import org.elasticsearch.index.mapper.MultiValuedBinaryDocValuesField;
import org.elasticsearch.test.ESTestCase;
import org.junit.After;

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
import java.util.function.Supplier;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;

public class WildcardAutomatonCacheTests extends ESTestCase {

    private static final String[] NON_ASCII = { "héllo", "HÉLLO", "bücher.de", "пример.рф", "例え.テスト", "a😀b", "ǅemal", "straße" };

    @After
    public void disableNodeCache() {
        WildcardAutomatonCache.setNodeCache(null);
    }

    /**
     * Runs random wildcard, regexp and fuzzy queries over random ASCII and non-ASCII values with the cache off, then twice with
     * it on (a miss, then a hit) in a shuffled order that mixes keys differing only in one flag, and expects the same matches.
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
        List<Supplier<Query>> queries = new ArrayList<>();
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
                    () -> BinaryDvConfirmedQuery.fromWildcardQuery(Queries.ALL_DOCS_INSTANCE, "f", wildcard, caseInsensitive, false, null)
                );
            }
            queries.add(
                () -> BinaryDvConfirmedQuery.fromRegexpQuery(Queries.ALL_DOCS_INSTANCE, "f", regexp, RegExp.ALL, flags, 10000, false, null)
            );
            queries.add(
                () -> BinaryDvConfirmedQuery.fromRegexpQuery(Queries.ALL_DOCS_INSTANCE, "f", regexp, RegExp.ALL, 0, 10000, false, null)
            );
            queries.add(() -> {
                FuzzyQuery fuzzy = new FuzzyQuery(new Term("f", value), maxEdits, prefixLength, 50, transpositions);
                return BinaryDvConfirmedQuery.fromFuzzyQuery(Queries.ALL_DOCS_INSTANCE, "f", value, fuzzy, false, null);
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
                List<Integer> expected = new ArrayList<>();
                for (var query : queries) {
                    expected.add(searcher.count(query.get()));
                }

                WildcardAutomatonCache cache = new WildcardAutomatonCache(64 << 20, 2 << 20);
                WildcardAutomatonCache.setNodeCache(cache);
                for (int round = 0; round < 2; round++) {
                    List<Integer> order = new ArrayList<>();
                    for (int i = 0; i < queries.size(); i++) {
                        order.add(i);
                    }
                    Collections.shuffle(order, random());
                    for (int i : order) {
                        Query query = queries.get(i).get();
                        assertThat(query.toString(), searcher.count(query), equalTo(expected.get(i)));
                    }
                }
                assertThat(cache.size(), greaterThan(0));
            }
        }
    }

    public void testRegexpMatchesAllIsCached() {
        MappedFieldType fieldType = new WildcardFieldMapper.Builder("field", IndexVersion.current()).build(
            MapperBuilderContext.root(false, false)
        ).fieldType();
        WildcardAutomatonCache cache = new WildcardAutomatonCache(1 << 20, 1 << 20);
        WildcardAutomatonCache.setNodeCache(cache);
        for (int round = 0; round < 2; round++) {
            Query all = fieldType.regexpQuery(".*", RegExp.ALL, 0, 10000, null, WildcardFieldMapperTests.MOCK_CONTEXT);
            assertThat(all, instanceOf(FieldExistsQuery.class));
            Query some = fieldType.regexpQuery("ab.*", RegExp.ALL, 0, 10000, null, WildcardFieldMapperTests.MOCK_CONTEXT);
            assertThat(some, not(instanceOf(FieldExistsQuery.class)));
        }
        // the two "matches all" checks and the run automaton of "ab.*"
        assertThat(cache.size(), equalTo(3));
    }

    public void testFailedBuildsAreNotCached() throws IOException {
        WildcardAutomatonCache cache = new WildcardAutomatonCache(1 << 20, 1 << 20);
        WildcardAutomatonCache.setNodeCache(cache);
        for (int round = 0; round < 2; round++) {
            expectThrows(
                IllegalArgumentException.class,
                () -> BinaryDvConfirmedQuery.fromWildcardQuery(Queries.ALL_DOCS_INSTANCE, "f", "*a????????????*", false, false, null)
            );
        }
        assertThat(cache.size(), equalTo(0));
    }

    public void testFullCacheKeepsEntriesAndRejectsNewOnes() {
        long maxBytes = between(10_000, 50_000);
        long maxEntryBytes = between(500, 5_000);
        WildcardAutomatonCache cache = new WildcardAutomatonCache(maxBytes, maxEntryBytes);
        Set<String> cached = new HashSet<>();
        for (int i = 0; i < 1000; i++) {
            long size = between(0, 6_000);
            String key = "key" + i;
            cache.insert(key, (Accountable) () -> size);
            if (cache.lookup(key) != null) {
                cached.add(key);
            }
            assertThat(cache.bytes(), lessThanOrEqualTo(maxBytes));
        }
        for (String key : cached) {
            assertNotNull("entry [" + key + "] was evicted", cache.lookup(key));
        }
        assertThat(cache.size(), equalTo(cached.size()));
        assertThat(cache.fullRejections(), greaterThan(0L));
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
