/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.columnar;

import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LogDocMergePolicy;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.store.Directory;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.Automata;
import org.elasticsearch.columnar.predicatecache.BlockPredicateCache;
import org.elasticsearch.columnar.predicatecache.BlockStates;
import org.elasticsearch.columnar.string.ColumnarStringBinaryDocValues;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static org.elasticsearch.columnar.ColumnarStringQueryTestUtils.found;
import static org.elasticsearch.columnar.ColumnarStringQueryTestUtils.indexOneSegment;
import static org.elasticsearch.columnar.ColumnarTestUtils.columnarCodec;
import static org.elasticsearch.columnar.ColumnarTestUtils.formatFor;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * What the block predicate cache must never do: answer one query with another's entry, forget how to answer after
 * evicting, go wrong when searches share an entry, or depend on how a column is laid out. Every answer is checked
 * against brute force over the slots, with the cache the segment's producer built, so the default block size is the
 * one under test.
 */
public class BlockPredicateCacheCorrectnessTests extends BlockPredicateCacheTestCase {

    private static final String FIELD = "kw";
    private static final String[] TERMS = { "alpha", "alpine", "bravo", "charlie", "delta", "hot", "warm" };

    /** A query to build, and what a slot has to be for a document to match it. Built afresh each time, so equal ones are separate objects. */
    private record Case(String name, Supplier<Query> query, Predicate<BytesRef> slot) {}

    /** As {@code assertEquals} on the documents, but says where they first differ rather than printing both lists. */
    private static void assertDocs(String message, List<Integer> expected, List<Integer> actual) {
        if (expected.equals(actual)) {
            return;
        }
        int at = 0;
        while (at < expected.size() && at < actual.size() && expected.get(at).equals(actual.get(at))) {
            at++;
        }
        fail(
            message
                + ": expected "
                + expected.size()
                + " documents, found "
                + actual.size()
                + "; first difference at index "
                + at
                + " (expected "
                + (at < expected.size() ? expected.get(at) : "end")
                + ", found "
                + (at < actual.size() ? actual.get(at) : "end")
                + ")"
        );
    }

    private static BytesRef bytes(String value) {
        return new BytesRef(value);
    }

    private static List<Case> cases() {
        return cases(false);
    }

    /** @param singleValued whether the column holds raw value bytes, rather than the payload that carries a count of slots */
    private static List<Case> cases(boolean singleValued) {
        final List<Case> cases = new ArrayList<>();
        // The same bytes asked three ways, which only the key tells apart when the answers happen to agree.
        cases.add(
            new Case(
                "term hot",
                () -> ColumnarStringTermQuery.term(FIELD, bytes("hot"), singleValued, ScanBudget.UNLIMITED),
                s -> s.utf8ToString().equals("hot")
            )
        );
        cases.add(
            new Case(
                "prefix hot",
                () -> ColumnarStringTermQuery.prefix(FIELD, bytes("hot"), singleValued, ScanBudget.UNLIMITED),
                s -> s.utf8ToString().startsWith("hot")
            )
        );
        cases.add(
            new Case(
                "contains hot",
                () -> ColumnarStringTermQuery.contains(FIELD, bytes("hot"), singleValued, ScanBudget.UNLIMITED),
                s -> s.utf8ToString().contains("hot")
            )
        );
        cases.add(
            new Case(
                "term warm",
                () -> ColumnarStringTermQuery.term(FIELD, bytes("warm"), singleValued, ScanBudget.UNLIMITED),
                s -> s.utf8ToString().equals("warm")
            )
        );
        cases.add(
            new Case(
                "prefix al",
                () -> ColumnarStringTermQuery.prefix(FIELD, bytes("al"), singleValued, ScanBudget.UNLIMITED),
                s -> s.utf8ToString().startsWith("al")
            )
        );
        cases.add(
            new Case(
                "contains ar",
                () -> ColumnarStringTermQuery.contains(FIELD, bytes("ar"), singleValued, ScanBudget.UNLIMITED),
                s -> s.utf8ToString().contains("ar")
            )
        );
        cases.add(
            new Case(
                "empty term",
                () -> ColumnarStringTermQuery.term(FIELD, bytes(""), singleValued, ScanBudget.UNLIMITED),
                s -> s.length == 0
            )
        );
        cases.add(
            new Case(
                "any of hot, warm",
                () -> new ColumnarStringAnyOfQuery(FIELD, List.of(bytes("hot"), bytes("warm")), singleValued, ScanBudget.UNLIMITED),
                s -> s.utf8ToString().equals("hot") || s.utf8ToString().equals("warm")
            )
        );
        cases.add(
            new Case(
                "any of hot",
                () -> new ColumnarStringAnyOfQuery(FIELD, List.of(bytes("hot")), singleValued, ScanBudget.UNLIMITED),
                s -> s.utf8ToString().equals("hot")
            )
        );
        for (boolean lower : new boolean[] { true, false }) {
            for (boolean upper : new boolean[] { true, false }) {
                cases.add(
                    new Case(
                        "range [alpine, hot] " + lower + upper,
                        () -> new ColumnarStringRangeQuery(
                            FIELD,
                            bytes("alpine"),
                            lower,
                            bytes("hot"),
                            upper,
                            singleValued,
                            ScanBudget.UNLIMITED
                        ),
                        s -> {
                            final int low = s.compareTo(bytes("alpine"));
                            final int high = s.compareTo(bytes("hot"));
                            return (lower ? low >= 0 : low > 0) && (upper ? high <= 0 : high < 0);
                        }
                    )
                );
            }
        }
        cases.add(
            new Case(
                "automaton hot",
                () -> new ColumnarStringAutomatonQuery(FIELD, Automata.makeString("hot"), "hot", singleValued, ScanBudget.UNLIMITED),
                s -> s.utf8ToString().equals("hot")
            )
        );
        cases.add(
            new Case(
                "automaton warm",
                () -> new ColumnarStringAutomatonQuery(FIELD, Automata.makeString("warm"), "warm", singleValued, ScanBudget.UNLIMITED),
                s -> s.utf8ToString().equals("warm")
            )
        );
        return cases;
    }

    /** Documents in runs of one value, so blocks of every state occur, with some absent, some empty, and some with several slots. */
    private static BytesRef[][] documents(int count) {
        final BytesRef[][] docs = new BytesRef[count][];
        int d = 0;
        while (d < count) {
            final int length = between(50, 3000);
            final int kind = between(0, 5);
            final String run = TERMS[between(0, TERMS.length - 1)];
            for (int i = 0; i < length && d < count; i++, d++) {
                docs[d] = switch (kind) {
                    case 0 -> new BytesRef[] { bytes(run) };
                    case 1 -> new BytesRef[] { bytes(TERMS[d % TERMS.length]) };
                    case 2 -> null;
                    case 3 -> new BytesRef[0];
                    case 4 -> randomBoolean()
                        ? new BytesRef[] { bytes(run), null, bytes(TERMS[d % TERMS.length]) }
                        : new BytesRef[] { null };
                    case 5 -> new BytesRef[] { bytes(d % 7 == 0 ? "" : "cold-" + d) };
                    default -> throw new AssertionError();
                };
            }
        }
        return docs;
    }

    private static List<Integer> expected(BytesRef[][] docs, Predicate<BytesRef> slot) {
        final List<Integer> matching = new ArrayList<>();
        for (int d = 0; d < docs.length; d++) {
            if (docs[d] == null) {
                continue;
            }
            for (BytesRef value : docs[d]) {
                // A null slot is no value, so it is no match whatever the predicate says of nothing.
                if (value != null && slot.test(value)) {
                    matching.add(d);
                    break;
                }
            }
        }
        return matching;
    }

    /** Whether a document holds a null slot, which only the older format versions write. */
    private static boolean holdsNullSlots(BytesRef[][] docs) {
        for (BytesRef[] slots : docs) {
            if (slots != null) {
                for (BytesRef slot : slots) {
                    if (slot == null) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private static DirectoryReader open(Directory dir, BytesRef[][] docs) throws IOException {
        // The current format version has no null slots, so data that holds one is written in the last that has them.
        indexOneSegment(dir, columnarCodec(formatFor(field -> ColumnarFieldType.STRING, holdsNullSlots(docs))), FIELD, docs);
        return DirectoryReader.open(dir);
    }

    private static BlockPredicateCache cacheOf(DirectoryReader reader) throws IOException {
        final LeafReader leaf = reader.leaves().get(0).reader();
        return ((ColumnarStringBinaryDocValues) leaf.getBinaryDocValues(FIELD)).predicateCache();
    }

    public void testQueriesThatDifferGetSeparateEntries() throws IOException {
        final BytesRef[][] docs = documents(between(9000, 20000));
        try (Directory dir = newDirectory(); DirectoryReader reader = open(dir, docs)) {
            final IndexSearcher searcher = new IndexSearcher(reader);
            searcher.setQueryCache(null);
            final BlockPredicateCache cache = cacheOf(reader);
            assertNotNull("the cache is on by default", cache);
            final List<Case> cases = cases();
            for (int run = 0; run < 2; run++) {
                for (Case c : cases) {
                    assertDocs(c.name() + " run " + run, expected(docs, c.slot()), found(searcher, c.query().get()));
                }
            }
            assertEquals("one entry for each distinct query", cases.size(), cache.size());
            // A run through a searcher reads the whole segment, so it decides every block, whatever path its bulk scorer takes.
            for (Case c : cases) {
                assertEquals(c.name() + " left blocks undecided", 0, cache.states(c.query().get()).histogram()[BlockStates.UNKNOWN]);
            }
            // Built again, so equal but not the same object: they must find the entries already there.
            for (Case c : cases) {
                assertDocs(c.name() + " rebuilt", expected(docs, c.slot()), found(searcher, c.query().get()));
            }
            assertEquals("equal queries share an entry", cases.size(), cache.size());
        }
    }

    public void testEvictionKeepsAnswersRight() throws IOException {
        final BytesRef[][] docs = documents(between(6000, 12000));
        try (Directory dir = newDirectory(); DirectoryReader reader = open(dir, docs)) {
            final IndexSearcher searcher = new IndexSearcher(reader);
            searcher.setQueryCache(null);
            final BlockPredicateCache cache = cacheOf(reader);
            final int queries = BlockPredicateCache.DEFAULT_MAX_ENTRIES * 2 + 20;
            for (int round = 0; round < 2; round++) {
                for (int i = 0; i < queries; i++) {
                    final String prefix = "cold-" + i;
                    assertDocs(
                        "prefix " + prefix + " round " + round,
                        expected(docs, s -> s.utf8ToString().startsWith(prefix)),
                        found(searcher, ColumnarStringTermQuery.prefix(FIELD, bytes(prefix), false, ScanBudget.UNLIMITED))
                    );
                    assertThat(cache.size(), lessThanOrEqualTo(BlockPredicateCache.DEFAULT_MAX_ENTRIES));
                }
            }
        }
    }

    public void testConcurrentSearchesOfOneSegment() throws IOException {
        final BytesRef[][] docs = documents(between(9000, 20000));
        try (Directory dir = newDirectory(); DirectoryReader reader = open(dir, docs)) {
            final IndexSearcher searcher = new IndexSearcher(reader);
            searcher.setQueryCache(null);
            final List<Case> cases = cases();
            final List<List<Integer>> expected = new ArrayList<>();
            for (Case c : cases) {
                expected.add(expected(docs, c.slot()));
            }
            final int threads = between(3, 8);
            final long[] seeds = new long[threads];
            for (int i = 0; i < threads; i++) {
                seeds[i] = randomLong();
            }
            startInParallel(threads, t -> {
                // A generator of the thread's own: the test's is bound to the thread running the test.
                final Random random = new Random(seeds[t]);
                try {
                    for (int i = 0; i < 60; i++) {
                        final int one = random.nextInt(cases.size());
                        if (random.nextBoolean()) {
                            assertDocs(cases.get(one).name(), expected.get(one), found(searcher, cases.get(one).query().get()));
                        } else {
                            // Combined with another query, which drives this one by advance: led by it, excluding it, or
                            // either of the two.
                            final int other = random.nextInt(cases.size());
                            final Query first = cases.get(one).query().get();
                            final Query second = cases.get(other).query().get();
                            final BooleanQuery.Builder combined = new BooleanQuery.Builder();
                            final Set<Integer> want = new TreeSet<>(expected.get(one));
                            switch (random.nextInt(3)) {
                                case 0 -> {
                                    combined.add(first, BooleanClause.Occur.MUST).add(second, BooleanClause.Occur.FILTER);
                                    want.retainAll(expected.get(other));
                                }
                                case 1 -> {
                                    combined.add(first, BooleanClause.Occur.MUST).add(second, BooleanClause.Occur.MUST_NOT);
                                    want.removeAll(expected.get(other));
                                }
                                case 2 -> {
                                    combined.add(first, BooleanClause.Occur.SHOULD)
                                        .add(second, BooleanClause.Occur.SHOULD)
                                        .setMinimumNumberShouldMatch(1);
                                    want.addAll(expected.get(other));
                                }
                                default -> throw new AssertionError();
                            }
                            final Query query = combined.build();
                            assertDocs(query.toString(), new ArrayList<>(want), found(searcher, query));
                        }
                    }
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            });
        }
    }

    public void testMultiValuedDocuments() throws IOException {
        final BytesRef[][] docs = documents(between(9000, 20000));
        try (Directory dir = newDirectory(); DirectoryReader reader = open(dir, docs)) {
            final IndexSearcher searcher = new IndexSearcher(reader);
            searcher.setQueryCache(null);
            for (int run = 0; run < 3; run++) {
                for (Case c : cases()) {
                    assertDocs(c.name() + " run " + run, expected(docs, c.slot()), found(searcher, c.query().get()));
                }
            }
        }
    }

    /** Few distinct values, so the column carries a dictionary and the wrapped iterator matches over ordinals. */
    public void testDictionaryColumn() throws IOException {
        final int count = between(9000, 20000);
        final BytesRef[][] docs = new BytesRef[count][];
        int d = 0;
        while (d < count) {
            final int length = between(100, 3000);
            final String run = TERMS[between(0, TERMS.length - 1)];
            final boolean mixed = randomBoolean();
            for (int i = 0; i < length && d < count; i++, d++) {
                docs[d] = new BytesRef[] { bytes(mixed ? TERMS[(d * 7) % TERMS.length] : run) };
            }
        }
        try (Directory dir = newDirectory(); DirectoryReader reader = open(dir, docs)) {
            final IndexSearcher searcher = new IndexSearcher(reader);
            searcher.setQueryCache(null);
            for (int run = 0; run < 3; run++) {
                for (Case c : cases()) {
                    assertDocs(c.name() + " run " + run, expected(docs, c.slot()), found(searcher, c.query().get()));
                }
            }
        }
    }

    public void testSwitchedOff() throws IOException {
        final BytesRef[][] docs = documents(between(9000, 20000));
        BlockPredicateCache.setDefaultBlockShift(0);
        try (Directory dir = newDirectory(); DirectoryReader reader = open(dir, docs)) {
            assertNull(cacheOf(reader));
            final IndexSearcher searcher = new IndexSearcher(reader);
            searcher.setQueryCache(null);
            for (Case c : cases()) {
                assertDocs(c.name(), expected(docs, c.slot()), found(searcher, c.query().get()));
            }
        } finally {
            BlockPredicateCache.setDefaultBlockShift(BlockPredicateCache.DEFAULT_BLOCK_SHIFT);
        }
    }

    /**
     * A column written as raw value bytes, which is how a field of one value is framed. It is the same reader behind the
     * same wrapper, but the queries ask for it differently, and nothing else here writes it.
     */
    public void testRawValueFraming() throws IOException {
        final int count = between(9000, 20000);
        final List<String> values = new ArrayList<>();
        while (values.size() < count) {
            final int length = between(50, 3000);
            final int kind = between(0, 4);
            final String run = TERMS[between(0, TERMS.length - 1)];
            for (int i = 0; i < length && values.size() < count; i++) {
                final int d = values.size();
                values.add(switch (kind) {
                    case 0 -> run;
                    case 1 -> TERMS[d % TERMS.length];
                    case 2 -> null;
                    case 3 -> d % 7 == 0 ? "" : "cold-" + d;
                    case 4 -> randomBoolean() ? run : null;
                    default -> throw new AssertionError();
                });
            }
        }
        final BytesRef[][] docs = new BytesRef[count][];
        try (Directory dir = newDirectory()) {
            final IndexWriterConfig iwc = new IndexWriterConfig().setCodec(ColumnarTestUtils.singleValuedStringCodec())
                .setMergePolicy(new LogDocMergePolicy());
            try (IndexWriter writer = new IndexWriter(dir, iwc)) {
                for (int d = 0; d < count; d++) {
                    final Document doc = new Document();
                    if (values.get(d) != null) {
                        docs[d] = new BytesRef[] { bytes(values.get(d)) };
                        doc.add(new Field(FIELD, bytes(values.get(d)), ColumnarTestUtils.columnarBinaryFieldType()));
                    }
                    writer.addDocument(doc);
                }
                writer.forceMerge(1);
            }
            try (DirectoryReader reader = DirectoryReader.open(dir)) {
                final BlockPredicateCache cache = cacheOf(reader);
                assertNotNull("the cache is on for this framing too", cache);
                final List<Case> cases = cases(true);
                final IndexSearcher searcher = new IndexSearcher(reader);
                searcher.setQueryCache(null);
                for (int run = 0; run < 3; run++) {
                    for (Case c : cases) {
                        assertDocs(c.name() + " run " + run, expected(docs, c.slot()), found(searcher, c.query().get()));
                    }
                }
                assertEquals("one entry for each distinct query", cases.size(), cache.size());
                int decided = 0;
                for (Case c : cases) {
                    final int[] histogram = cache.states(c.query().get()).histogram();
                    decided += histogram[BlockStates.NONE] + histogram[BlockStates.ALL] + histogram[BlockStates.MIXED];
                }
                assertTrue("the queries recorded what they found", decided > 0);

                // A field read as an overlay of layers is no column, so it takes no entry and is scanned a document at a time.
                final IndexSearcher overlay = new IndexSearcher(ColumnarTestUtils.hideTheColumn(reader));
                overlay.setQueryCache(null);
                for (Case c : cases) {
                    assertDocs(c.name() + " through an overlay", expected(docs, c.slot()), found(overlay, c.query().get()));
                }
                assertEquals("an overlay leaves the cache as it was", cases.size(), cache.size());
            }
        }
    }
}
