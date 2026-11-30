/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.lucene.pass;

import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.search.BulkScorer;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.DocIdStream;
import org.apache.lucene.search.LeafCollector;
import org.apache.lucene.search.Scorable;
import org.apache.lucene.search.ScoreMode;
import org.apache.lucene.search.Weight;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.FixedBitSet;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.DocBlock;
import org.elasticsearch.compute.data.DocVector;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.lucene.IndexedByShardIdFromSingleton;
import org.elasticsearch.compute.lucene.query.DataPartitioning;
import org.elasticsearch.compute.lucene.query.LuceneOperator;
import org.elasticsearch.compute.lucene.query.LuceneSliceQueue;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperator;
import org.elasticsearch.compute.lucene.query.LuceneSourceOperatorTests.MockShardContext;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.compute.test.ComputeTestCase;
import org.elasticsearch.compute.test.TestDriverFactory;
import org.elasticsearch.compute.test.TestDriverRunner;
import org.elasticsearch.compute.test.TestResultPageSinkOperator;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;

/**
 * A pass whose root has no stage keeps every live doc of the segment it runs on, so a pass does not need a filter to run: it still
 * works in windows, honors a limit and the competitive docs of a collector, and carries the columns of the docs it emits.
 */
public class EmptyPassTests extends ComputeTestCase {
    private SourcePassFixture index;
    private MockShardContext shard;

    @Before
    public void buildIndex() throws IOException {
        index = new SourcePassFixture();
        shard = new MockShardContext(index.reader, 0);
    }

    @After
    public void closeIndex() throws IOException {
        index.close();
    }

    public void testEveryLiveDocIsEmittedOnce() throws IOException {
        List<Row> rows = run(randomFrom(DataPartitioning.values()), LuceneOperator.NO_LIMIT, between(16, 1024));

        TreeSet<Integer> everyLiveDoc = index.expected(doc -> true);
        assertThat(rows, hasSize(everyLiveDoc.size()));
        assertThat(rows.stream().map(Row::doc).collect(Collectors.toCollection(TreeSet::new)), equalTo(everyLiveDoc));
        assertThat(everyLiveDoc.size(), greaterThan(0));
    }

    public void testEveryRowCarriesTheValuesOfItsOwnDoc() throws IOException {
        for (Row row : run(randomFrom(DataPartitioning.values()), LuceneOperator.NO_LIMIT, between(16, 1024))) {
            assertThat(row.quantity, equalTo(index.quantity[row.doc]));
            assertThat(row.price, equalTo(index.price[row.doc]));
        }
    }

    public void testALimitCutsTheStreamAndKeepsTheCarriedColumnsAligned() throws IOException {
        int limit = between(1, index.expected(doc -> true).size() - 1);

        List<Row> rows = run(DataPartitioning.SHARD, limit, between(16, 128));

        assertThat(rows, hasSize(limit));
        assertThat(rows.stream().map(Row::doc).toList(), equalTo(new ArrayList<>(index.expected(doc -> true)).subList(0, limit)));
        for (Row row : rows) {
            assertThat(row.quantity, equalTo(index.quantity[row.doc]));
        }
    }

    public void testOnlyTheCompetitiveLiveDocsAreCollectedAndNothingIsLoaded() throws IOException {
        SourcePassFixture.Columns columns = new SourcePassFixture.Columns(blockFactory());
        for (LeafReaderContext leaf : index.reader.leaves()) {
            FixedBitSet competitive = new FixedBitSet(leaf.reader().maxDoc());
            for (int doc = 0; doc < competitive.length(); doc++) {
                if (randomInt(3) == 0) {
                    competitive.set(doc);
                }
            }
            List<Integer> collected = new ArrayList<>();
            scorer(columns, leaf).score(
                new Collecting(collected, new BitSetIterator(competitive, competitive.cardinality())),
                leaf.reader().getLiveDocs(),
                0,
                DocIdSetIterator.NO_MORE_DOCS
            );

            TreeSet<Integer> expected = new TreeSet<>();
            for (int doc = competitive.nextSetBit(0); doc != DocIdSetIterator.NO_MORE_DOCS; doc = nextSetBit(competitive, doc + 1)) {
                if (index.deleted[leaf.docBase + doc] == false) {
                    expected.add(doc);
                }
            }
            assertThat(new TreeSet<>(collected), equalTo(expected));
            assertThat(collected, hasSize(expected.size()));
        }
        assertThat(columns.loaded, is(empty()));
    }

    private static int nextSetBit(FixedBitSet bits, int from) {
        return from >= bits.length() ? DocIdSetIterator.NO_MORE_DOCS : bits.nextSetBit(from);
    }

    private BulkScorer scorer(SourcePassFixture.Columns columns, LeafReaderContext leaf) throws IOException {
        SourcePassQuery query = new SourcePassQuery(
            () -> SourcePass.of(new AndStage(), columns),
            randomFrom(37, 64, 128, 4096),
            "no stage"
        );
        Weight weight = query.createWeight(index.searcher, ScoreMode.COMPLETE_NO_SCORES, 1f);
        return weight.scorerSupplier(leaf).bulkScorer();
    }

    private LuceneSourceOperator.Factory operator(DataPartitioning partitioning, int limit, int maxPageSize, BlockFactory factory) {
        SourcePassQuery query = new SourcePassQuery(
            driver -> new SourcePass(
                new AndStage(),
                new SourcePassFixture.Columns(factory),
                List.of("quantity", "price"),
                List.of(ElementType.LONG, ElementType.LONG)
            ),
            randomFrom(37, 64, 128, 4096),
            "no stage"
        );
        return new LuceneSourceOperator.Factory(
            new IndexedByShardIdFromSingleton<>(shard),
            ignored -> List.of(new LuceneSliceQueue.QueryAndTags(query, List.of())),
            partitioning,
            DataPartitioning.AutoStrategy.DEFAULT,
            LuceneOperator.SMALL_INDEX_BOUNDARY,
            1,
            maxPageSize,
            limit,
            false,
            () -> 0L,
            randomFrom(1, LuceneSliceQueue.MIN_DOCS_PER_SLICE),
            QueryWarnings.EMIT
        );
    }

    private record Row(int doc, Long quantity, Long price) {}

    private List<Row> run(DataPartitioning partitioning, int limit, int maxPageSize) {
        BlockFactory factory = blockFactory();
        DriverContext driverContext = new DriverContext(nonBreakingBigArrays(), factory, null);
        List<Page> pages = new ArrayList<>();
        SourceOperator operator = operator(partitioning, limit, maxPageSize, factory).get(driverContext);
        new TestDriverRunner().run(
            TestDriverFactory.create(driverContext, operator, List.of(), new TestResultPageSinkOperator(pages::add))
        );
        List<LeafReaderContext> leaves = index.reader.leaves();
        List<Row> rows = new ArrayList<>();
        for (Page page : pages) {
            DocVector docs = ((DocBlock) page.getBlock(0)).asVector();
            LongBlock quantity = page.getBlock(1);
            LongBlock price = page.getBlock(2);
            assertThat(quantity.getPositionCount(), equalTo(page.getPositionCount()));
            for (int position = 0; position < page.getPositionCount(); position++) {
                int doc = leaves.get(docs.segments().getInt(position)).docBase + docs.docs().getInt(position);
                rows.add(
                    new Row(
                        doc,
                        quantity.isNull(position) ? null : quantity.getLong(quantity.getFirstValueIndex(position)),
                        price.isNull(position) ? null : price.getLong(price.getFirstValueIndex(position))
                    )
                );
            }
            page.releaseBlocks();
        }
        return rows;
    }

    private static final class Collecting implements LeafCollector {
        private final List<Integer> collected;
        private final DocIdSetIterator competitive;

        Collecting(List<Integer> collected, DocIdSetIterator competitive) {
            this.collected = collected;
            this.competitive = competitive;
        }

        @Override
        public void setScorer(Scorable scorer) {}

        @Override
        public void collect(DocIdStream stream) throws IOException {
            stream.forEach(collected::add);
        }

        @Override
        public void collect(int doc) {
            collected.add(doc);
        }

        @Override
        public DocIdSetIterator competitiveIterator() {
            return competitive;
        }
    }
}
